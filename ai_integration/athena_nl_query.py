"""
Ask a plain-English question about the foot-traffic data and get an answer,
without writing SQL yourself. This is the "natural-language querying over
Athena" integration: Bedrock (Claude) translates the question into Athena
SQL against the Glue Data Catalog tables the Scala jobs produced, the query
actually runs, and Claude is asked again to turn the raw result rows into a
plain-English answer.

Usage:
    python ai_integration/athena_nl_query.py \
        --database rag_restaurant_foot_traffic_db \
        --athena-output s3://my-bucket/athena-results/ \
        --region us-east-1 \
        "Which stores had the worst July 4th anomaly?"

Requires: boto3 (`pip install boto3`), an Athena workgroup with query
result permissions, and Bedrock model access for the chosen model (see
ai_integration/bedrock_insights.py / README.md for the access-request flow).
"""
import argparse
import json
import time

import boto3
import botocore.exceptions

# Kept in sync with the columns FootTrafficConversionJob.scala and
# HolidayAnomalyDetectionJob.scala actually write - giving the model the
# real schema instead of letting it guess column names.
SCHEMA = """\
Table conversion_rate (store_id, business_date, daypart level):
  store_id STRING, store_name STRING, region STRING, city STRING, state STRING,
  business_date TIMESTAMP, daypart STRING, visit_count INT, order_count INT,
  revenue DOUBLE, conversion_rate_pct DOUBLE, store_avg_visits DOUBLE,
  store_avg_conversion_pct DOUBLE, region_avg_conversion_pct DOUBLE,
  traffic_level STRING ('high'|'normal'|'low'),
  conversion_level STRING ('high'|'normal'|'low'),
  diagnosis STRING ('NORMAL'|'LOW_DEMAND'|'LOW_DEMAND_AND_WEAK_CONVERSION'|
    'OPERATIONAL_ISSUE_service_speed_or_staffing'|'CONVERSION_DRAG_investigate_menu_or_service')

Table holiday_anomalies (store_id, holiday occurrence level):
  store_id STRING, store_name STRING, region STRING, city STRING, state STRING,
  visit_date DATE, daypart STRING, holiday_name STRING, holiday_type STRING,
  day_of_week STRING, visit_count INT, baseline_visits DOUBLE,
  deviation_pct DOUBLE, expected_deviation_pct DOUBLE, stddev_deviation_pct DOUBLE,
  z_score DOUBLE,
  anomaly_flag STRING ('WITHIN_EXPECTED_BAND'|'POSITIVE_ANOMALY_possible_local_event'|
    'NEGATIVE_ANOMALY_possible_closure_or_issue')
"""


class AthenaQueryError(Exception):
    """Raised when an Athena query execution fails; carries the reason Athena gave."""


def call_bedrock(prompt: str, model_id: str, region: str, max_tokens: int = 800) -> str:
    client = boto3.client("bedrock-runtime", region_name=region)
    body = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": max_tokens,
        "messages": [{"role": "user", "content": prompt}],
    }
    try:
        response = client.invoke_model(modelId=model_id, body=json.dumps(body))
    except client.exceptions.ResourceNotFoundException:
        raise SystemExit(
            f"Model '{model_id}' isn't available in {region}. Run "
            f"`aws bedrock list-inference-profiles --region {region}` "
            "and pass a valid --model-id."
        )
    except client.exceptions.AccessDeniedException:
        raise SystemExit(
            f"Account isn't entitled to '{model_id}' yet. Open it in the "
            "Bedrock console's Model Playground once to complete the "
            "use-case/access step, then retry."
        )
    payload = json.loads(response["body"].read())
    return payload["content"][0]["text"]


NOT_APPLICABLE = "NOT_APPLICABLE"
KNOWN_TABLES = ("conversion_rate", "holiday_anomalies")


class NotApplicableError(Exception):
    """Raised when the question isn't answerable from this project's data."""


def generate_sql(question: str, database: str, model_id: str, region: str) -> str:
    prompt = f"""You write Amazon Athena SQL (the engine this workgroup runs does NOT support \
ILIKE - for case-insensitive text matching use LOWER(column) LIKE LOWER('%pattern%') instead). \
Given the schema below and a question, output ONLY the SQL query - no explanation, no markdown \
code fences, no trailing semicolon requirement either way. Reference tables as \
{database}.<table_name>. Keep it read-only (SELECT only). Add a sensible LIMIT (e.g. 20) unless \
the question implies an aggregate that returns few rows.

The schema below is the ONLY data you have access to - restaurant foot-traffic, POS conversion \
rates, and holiday/event traffic anomalies. If the question cannot be answered from this schema \
(general knowledge, unrelated topics, anything not about this store data), do not guess, invent \
a constant, or answer from your own knowledge. Instead output exactly the single token \
{NOT_APPLICABLE} and nothing else.

SCHEMA:
{SCHEMA}

QUESTION: {question}

SQL:"""
    sql = call_bedrock(prompt, model_id, region, max_tokens=1200).strip()
    # Strip markdown fences if the model added them anyway.
    if sql.startswith("```"):
        sql = sql.strip("`")
        sql = sql.split("\n", 1)[1] if "\n" in sql else sql
        if sql.lower().startswith("sql"):
            sql = sql.split("\n", 1)[1]
    sql = sql.strip().rstrip(";")

    if NOT_APPLICABLE in sql.upper() or not any(t in sql.lower() for t in KNOWN_TABLES):
        # Defense in depth: even if the model ignores the instruction above
        # and writes SQL that doesn't touch either known table (e.g. a bare
        # SELECT 'Topeka' AS answer), treat it the same as a refusal rather
        # than let a fabricated result flow through to Athena and get
        # reported back as if it came from this project's data.
        raise NotApplicableError(question)

    return sql


def repair_sql(question: str, database: str, bad_sql: str, error: str, model_id: str, region: str) -> str:
    prompt = f"""This Amazon Athena SQL query failed. Fix it. Output ONLY the corrected SQL - \
no explanation, no markdown code fences. Reference tables as {database}.<table_name>.

SCHEMA:
{SCHEMA}

ORIGINAL QUESTION: {question}

FAILED SQL:
{bad_sql}

ATHENA ERROR:
{error}

CORRECTED SQL:"""
    sql = call_bedrock(prompt, model_id, region, max_tokens=1200).strip()
    if sql.startswith("```"):
        sql = sql.strip("`")
        sql = sql.split("\n", 1)[1] if "\n" in sql else sql
        if sql.lower().startswith("sql"):
            sql = sql.split("\n", 1)[1]
    return sql.strip().rstrip(";")


def run_athena_query(sql: str, database: str, output_location: str, region: str):
    client = boto3.client("athena", region_name=region)
    try:
        exec_id = client.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": database},
            ResultConfiguration={"OutputLocation": output_location},
        )["QueryExecutionId"]
    except botocore.exceptions.ClientError as e:
        # Syntax/validation errors (e.g. a truncated or malformed query) are
        # rejected synchronously here, before a query execution even starts -
        # a different path than the FAILED-state case below, but it should
        # go through the same repair/retry flow in main().
        raise AthenaQueryError(e.response["Error"].get("Message", str(e)))

    while True:
        status = client.get_query_execution(QueryExecutionId=exec_id)["QueryExecution"]["Status"]
        state = status["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)

    if state != "SUCCEEDED":
        reason = status.get("StateChangeReason", "unknown error")
        raise AthenaQueryError(reason)

    columns = None
    rows = []
    next_token = None
    first_page = True
    while True:
        kwargs = {"QueryExecutionId": exec_id}
        if next_token:
            kwargs["NextToken"] = next_token
        page = client.get_query_results(**kwargs)
        result_set = page["ResultSet"]
        if columns is None:
            columns = [c["Label"] for c in result_set["ResultSetMetadata"]["ColumnInfo"]]
        data_rows = result_set["Rows"]
        start = 1 if first_page else 0  # first row of first page is the header
        for row in data_rows[start:]:
            rows.append([f.get("VarCharValue", "") for f in row["Data"]])
        first_page = False
        next_token = page.get("NextToken")
        if not next_token:
            break

    return columns, rows


def format_results(columns, rows, max_rows: int = 30) -> str:
    if not rows:
        return "(no rows returned)"
    lines = [",".join(columns)]
    for row in rows[:max_rows]:
        lines.append(",".join(row))
    if len(rows) > max_rows:
        lines.append(f"... ({len(rows) - max_rows} more rows)")
    return "\n".join(lines)


def answer_from_results(question: str, columns, rows, model_id: str, region: str) -> str:
    prompt = f"""A user asked this question about restaurant foot-traffic/conversion data: \
"{question}"

The following Athena query result answers it (CSV):
{format_results(columns, rows)}

Write a short, direct, plain-English answer using this data. Name specific stores where \
relevant. Do not restate the raw table."""
    return call_bedrock(prompt, model_id, region)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("question", help="A plain-English question about the data.")
    parser.add_argument("--database", default="rag_restaurant_foot_traffic_db")
    parser.add_argument("--athena-output", required=True,
                         help="S3 URI Athena can write query results to, e.g. s3://bucket/athena-results/")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--model-id", default="us.anthropic.claude-sonnet-4-6")
    args = parser.parse_args()

    try:
        sql = generate_sql(args.question, args.database, args.model_id, args.region)
    except NotApplicableError:
        raise SystemExit(
            "That question isn't answerable from this project's data (restaurant "
            "foot-traffic, POS conversion rates, and holiday anomalies only). "
            "Try one of the example questions in README.md step 8."
        )
    print("\n===== GENERATED SQL =====\n")
    print(sql)

    try:
        columns, rows = run_athena_query(sql, args.database, args.athena_output, args.region)
    except AthenaQueryError as e:
        print(f"\n(Query failed: {e} - asking the model to fix it and retrying once)")
        sql = repair_sql(args.question, args.database, sql, str(e), args.model_id, args.region)
        print("\n===== CORRECTED SQL =====\n")
        print(sql)
        try:
            columns, rows = run_athena_query(sql, args.database, args.athena_output, args.region)
        except AthenaQueryError as e2:
            raise SystemExit(f"Athena query failed again: {e2}\n\nSQL was:\n{sql}")

    print("\n===== QUERY RESULTS =====\n")
    print(format_results(columns, rows))

    answer = answer_from_results(args.question, columns, rows, args.model_id, args.region)
    print("\n===== ANSWER =====\n")
    print(answer)


if __name__ == "__main__":
    main()
