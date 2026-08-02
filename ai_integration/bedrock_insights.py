"""
Turns the Glue jobs' Parquet output into a plain-English operations brief
using Amazon Bedrock (Claude). This is the "AI on top of the pipeline"
layer: the Glue jobs do the deterministic join/stats work in Scala, and
this script asks an LLM to read the resulting table and write the kind of
summary a regional ops manager would actually want - "these 3 stores need
attention, here's why, here's the likely cause."

Usage:
    python ai_integration/bedrock_insights.py \
        --bucket my-bucket \
        --conversion-prefix processed/conversion_rate \
        --anomaly-prefix processed/holiday_anomalies \
        --model-id anthropic.claude-3-5-sonnet-20241022-v2:0

Requires: boto3, pandas, pyarrow (`pip install boto3 pandas pyarrow`)
and Bedrock model access enabled for the chosen model in your AWS account/region.
"""
import argparse
import json

import boto3
import pandas as pd
import pyarrow.fs as pafs
import pyarrow.parquet as pq
from pyarrow.lib import ArrowIOError


def read_parquet_from_s3(bucket: str, prefix: str, region: str) -> pd.DataFrame:
    # Uses pyarrow's built-in Arrow-native S3 filesystem rather than
    # pandas' fsspec/s3fs path so there's no extra dependency to install
    # or version-mismatch with pyarrow.
    s3 = pafs.S3FileSystem(region=region)
    try:
        table = pq.read_table(f"{bucket}/{prefix}", filesystem=s3)
    except (FileNotFoundError, ArrowIOError) as e:
        raise SystemExit(
            f"Could not read s3://{bucket}/{prefix}/ - {e}\n"
            "Check that the Glue job actually wrote output there: "
            f"aws s3 ls s3://{bucket}/{prefix}/ --recursive"
        )
    return table.to_pandas()


def summarize_conversion(df: pd.DataFrame, top_n: int = 10) -> str:
    flagged = df[df["diagnosis"] != "NORMAL"].copy()
    flagged = flagged.sort_values("conversion_rate_pct").head(top_n)
    cols = [
        "store_id", "store_name", "region", "daypart", "visit_count",
        "order_count", "conversion_rate_pct", "region_avg_conversion_pct", "diagnosis",
    ]
    return flagged[cols].to_csv(index=False)


def summarize_anomalies(df: pd.DataFrame, top_n: int = 10) -> str:
    flagged = df[df["anomaly_flag"] != "WITHIN_EXPECTED_BAND"].copy()
    flagged["abs_z"] = flagged["z_score"].abs()
    flagged = flagged.sort_values("abs_z", ascending=False).head(top_n)
    cols = [
        "store_id", "store_name", "region", "holiday_name", "daypart",
        "visit_count", "baseline_visits", "deviation_pct", "z_score", "anomaly_flag",
    ]
    return flagged[cols].to_csv(index=False)


def build_prompt(conversion_csv: str, anomaly_csv: str) -> str:
    return f"""You are an operations analyst for a restaurant chain. Below are two \
extracts from a data pipeline: (1) stores flagged for a foot-traffic-vs-order \
conversion problem, and (2) stores with statistically anomalous traffic on \
holidays/events relative to their region and holiday type's expected pattern.

For each, write a short, plain-English brief a regional ops manager could act \
on this week. Group findings by likely root cause (staffing/service speed, \
low genuine demand, closures, local events worth repeating), name the specific \
stores, and end with a ranked list of the top 3 actions to take.

CONVERSION FLAGS (store/daypart level):
{conversion_csv}

HOLIDAY/EVENT ANOMALIES:
{anomaly_csv}
"""


def call_bedrock(prompt: str, model_id: str, region: str) -> str:
    client = boto3.client("bedrock-runtime", region_name=region)
    body = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 1500,
        "messages": [{"role": "user", "content": prompt}],
    }
    try:
        response = client.invoke_model(modelId=model_id, body=json.dumps(body))
    except client.exceptions.ResourceNotFoundException:
        raise SystemExit(
            f"Model '{model_id}' isn't available in {region} (retired, not "
            "enabled, or wrong ID for this region). List currently active "
            "Anthropic models and pass one explicitly with --model-id:\n\n"
            f"  aws bedrock list-foundation-models --region {region} "
            "--by-provider anthropic --query 'modelSummaries[].modelId'\n\n"
            "Newer Claude models on Bedrock are often only invocable through "
            "a cross-region inference profile (an ID prefixed 'us.' or "
            "'eu.') rather than the bare model ID - "
            f"`aws bedrock list-inference-profiles --region {region}` shows those."
        )
    payload = json.loads(response["body"].read())
    return payload["content"][0]["text"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--conversion-prefix", default="processed/conversion_rate")
    parser.add_argument("--anomaly-prefix", default="processed/holiday_anomalies")
    parser.add_argument(
        "--model-id",
        default="us.anthropic.claude-3-7-sonnet-20250219-v1:0",
        help=(
            "Bedrock model/inference-profile ID. Anthropic models age out of "
            "Bedrock over time - if you get ResourceNotFoundException, run "
            "`aws bedrock list-foundation-models --by-provider anthropic` "
            "to find a currently active one and pass it here."
        ),
    )
    parser.add_argument("--region", default="us-east-1")
    args = parser.parse_args()

    conversion_df = read_parquet_from_s3(args.bucket, args.conversion_prefix, args.region)
    anomaly_df = read_parquet_from_s3(args.bucket, args.anomaly_prefix, args.region)

    prompt = build_prompt(
        summarize_conversion(conversion_df),
        summarize_anomalies(anomaly_df),
    )
    brief = call_bedrock(prompt, args.model_id, args.region)

    print("\n===== AI-GENERATED OPS BRIEF =====\n")
    print(brief)


if __name__ == "__main__":
    main()
