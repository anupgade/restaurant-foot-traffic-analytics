# Foot-Traffic Analytics Pipeline (AWS Glue, Scala, S3, Athena, Bedrock)

A sample AWS data pipeline that showcases: a Glue ETL pipeline over S3, run real
analytical logic (not just pass-through copies), and put an LLM on top of
the output to turn numbers into an operational brief.

It implements two analyses:

1. **Foot-traffic-to-order conversion rate** — joins foot-traffic visits
   against POS order counts per store/daypart and classifies each
   store/daypart as `NORMAL`, `LOW_DEMAND`, or
   `OPERATIONAL_ISSUE_service_speed_or_staffing` (high traffic, weak
   conversion). This distinction is only possible because POS data is
   joined in — a pure foot-traffic vendor can't make this call.

2. **Holiday / event-driven anomaly detection** — instead of a flat "traffic
   moved X% on a holiday" rule, it builds an *expected deviation band* per
   `(region, holiday_type)` — e.g. a suburban store near fireworks and a
   downtown lunch spot are expected to move in opposite directions on July
   4th — then z-scores each store's actual deviation against that band.
   What gets flagged is genuinely unusual behavior for that kind of store on
   that kind of day: a closure, a bad review, a broken sign, or a local
   event worth capitalizing on next year.

Both are implemented as **Scala Spark jobs running on AWS Glue** (not
PySpark), packaged as a single fat jar.

## Architecture

```
S3 raw/                     AWS Glue (Scala, Glue 4.0)                S3 processed/
 ├─ stores.csv        ┐                                         ┌─ conversion_rate/*.parquet
 ├─ foot_traffic.csv  ├─▶ FootTrafficConversionJob.scala  ──────┤
 ├─ pos_transactions   │                                        │
 ├─ holiday_calendar.csv                                        │
                       └─▶ HolidayAnomalyDetectionJob.scala ────┴─ holiday_anomalies/*.parquet
                                                                          │
                                                          Glue Crawler ───┤
                                                                          ▼
                                                          Glue Data Catalog + Athena
                                                                          │
                                                                          ▼
                                              ai_integration/bedrock_insights.py
                                              (Bedrock/Claude narrative ops brief)
```

## Repo layout

```
data/generate_sample_data.py   Synthetic data generator (stores, foot traffic, POS, holidays)
sample_data/                   Generated CSVs (already included so you can deploy immediately)
glue_jobs/                     sbt project: the two Scala Glue jobs
  src/main/scala/com/ragrestaurant/glue/FootTrafficConversionJob.scala
  src/main/scala/com/ragrestaurant/glue/HolidayAnomalyDetectionJob.scala
infra/glue-pipeline.yaml       CloudFormation: S3 bucket, IAM role, Glue jobs, Glue DB, crawler
infra/placeholder.scala        No-op script Glue's ScriptLocation points to (see Notes below)
scripts/build_jar.sh           Compiles the Scala jar with sbt
scripts/deploy.sh              Deploys the stack, uploads jar + sample data
ai_integration/bedrock_insights.py   Reads Glue output, asks Bedrock/Claude for a plain-English brief
ai_integration/athena_nl_query.py    Ask a question in English, get it translated to Athena SQL, run, and answered
```

## Prerequisites

- AWS account + AWS CLI **v2** configured (`aws configure`) with permissions
  for CloudFormation, S3, Glue, IAM, and (for the AI step) Bedrock. AWS CLI
  v1, or an old v2 build, won't recognize `aws bedrock ...` at all — check
  with `aws --version` and `aws bedrock help` if those commands 404.
- [sbt](https://www.scala-sbt.org/download.html) (and a JDK 8/11/17) to
  compile the Scala jar. Glue's own classes (`GlueContext`, `DynamicFrame`,
  `Job`, ...) aren't on Maven Central, so `glue_jobs/build.sbt` resolves them
  as a `provided` dependency from AWS's own public artifact repo
  (`aws-glue-etl-artifacts.s3.amazonaws.com`) — no Docker required.
- Python 3.9+ with `boto3`, `pandas`, `pyarrow` (`pip install boto3 pandas pyarrow`) for the sample-data generator and AI step

## Step-by-step deployment

### 1. Pick a bucket name and region

Bucket names are globally unique in S3.

```bash
export BUCKET_NAME=my-rag-restaurant-foot-traffic-demo
export AWS_REGION=us-east-1
```

### 2. (Optional) Regenerate sample data

Sample CSVs are already checked in under `sample_data/`. To regenerate with
different volume/seed:

```bash
python3 data/generate_sample_data.py --out-dir sample_data --days 120
```

This produces `stores.csv`, `foot_traffic.csv`, `pos_transactions.csv`, and
`holiday_calendar.csv`, deliberately seeded with:
- Store `S007`, a downtown location with healthy traffic but a baked-in
  conversion penalty (simulated staffing gap) — the conversion job should
  flag it as `OPERATIONAL_ISSUE_service_speed_or_staffing`.
- Store `S003` closed on July 4th, and store `S002` with an unexpected
  local-event traffic spike — the anomaly job should flag both as outliers
  against their region's normal holiday pattern.

### 3. Build the Scala Glue job jar

```bash
./scripts/build_jar.sh
```

This runs `sbt assembly`, producing
`glue_jobs/target/scala-2.12/rag-restaurant-glue-jobs.jar`. The first run
downloads the Glue/Spark dependency tree and can take a few minutes.

If you'd rather not install sbt locally, you can build inside AWS's official
`aws-glue-libs` Docker image instead — `./scripts/build_jar.sh` prints the
exact command when sbt isn't found. That image is amd64-only, so on
Apple Silicon/arm64 hosts Docker has to emulate it; JVM builds under that
emulation can be unstable (`--platform linux/amd64` helps but isn't always
enough) — the native sbt path above avoids that entirely and is recommended.

### 4. Deploy the stack and upload data

```bash
./scripts/deploy.sh "$BUCKET_NAME" "$AWS_REGION"
```

This does (in order):
1. `aws cloudformation deploy` of `infra/glue-pipeline.yaml` — creates the
   S3 bucket, an IAM role for Glue, two Glue Jobs, a Glue Data Catalog
   database, and a crawler over `processed/`.
2. Builds the jar if it isn't already built, uploads it to
   `s3://$BUCKET_NAME/scripts/`.
3. Uploads `sample_data/*.csv` to `s3://$BUCKET_NAME/raw/`.

Or run the pieces manually:

```bash
aws cloudformation deploy \
  --stack-name rag-restaurant-foot-traffic \
  --template-file infra/glue-pipeline.yaml \
  --parameter-overrides BucketName="$BUCKET_NAME" \
  --capabilities CAPABILITY_NAMED_IAM \
  --region "$AWS_REGION"

aws s3 cp glue_jobs/target/scala-2.12/rag-restaurant-glue-jobs.jar \
  "s3://$BUCKET_NAME/scripts/rag-restaurant-glue-jobs.jar"
aws s3 cp infra/placeholder.scala \
  "s3://$BUCKET_NAME/scripts/placeholder.scala"

aws s3 cp sample_data/ "s3://$BUCKET_NAME/raw/" --recursive
```

### 5. Run the Glue jobs

```bash
aws glue start-job-run --job-name rag-restaurant-foot-traffic-conversion-rate --region "$AWS_REGION"
aws glue start-job-run --job-name rag-restaurant-foot-traffic-holiday-anomaly --region "$AWS_REGION"
```

Check status:

```bash
aws glue get-job-runs --job-name rag-restaurant-foot-traffic-conversion-rate \
  --region "$AWS_REGION" --query 'JobRuns[0].JobRunState'
```

Each takes a few minutes on `G.1X` workers. Output lands at
`s3://$BUCKET_NAME/processed/conversion_rate/` and
`s3://$BUCKET_NAME/processed/holiday_anomalies/`, partitioned by `region`,
written as Parquet.

What each job's Parquet output actually contains:
- `conversion_rate/` — one row per store/date/daypart, with `visit_count`,
  `order_count`, `conversion_rate_pct`, the store/regional baselines, and the
  `diagnosis` classification. Partitioned by `region`.
- `holiday_anomalies/` — one row per store/holiday occurrence, with
  `visit_count`, `baseline_visits`, `deviation_pct`, `z_score`, and
  `anomaly_flag`. Also partitioned by `region`.

### 6. Crawl the output and query with Athena

```bash
aws glue start-crawler --name rag-restaurant-foot-traffic-processed-crawler --region "$AWS_REGION"
```

Once it finishes, the tables `conversion_rate` and `holiday_anomalies` are
queryable in Athena against database `rag_restaurant_foot_traffic_db`:

```sql
SELECT store_name, daypart, conversion_rate_pct, diagnosis
FROM rag_restaurant_foot_traffic_db.conversion_rate
WHERE diagnosis <> 'NORMAL'
ORDER BY conversion_rate_pct;

SELECT store_name, holiday_name, deviation_pct, z_score, anomaly_flag
FROM rag_restaurant_foot_traffic_db.holiday_anomalies
WHERE anomaly_flag <> 'WITHIN_EXPECTED_BAND'
ORDER BY ABS(z_score) DESC;
```

### 7. Generate an AI ops brief

AWS retired the old "Model access" console page — Anthropic models on
Bedrock now need a one-time use-case/access step done through the
**Playground** instead of a checkbox:

1. Bedrock console → **Model catalog** → search **Claude** → open any Claude
   model → **Open in Playground** → send a test message.
2. If prompted with an access-request/use-case form, fill it out and submit.
   Some newer models (e.g. Sonnet 5 at time of writing) may stay pending for
   a review period rather than granting instantly — if that happens, fall
   back to whichever Claude model *does* work in the Playground for now.
3. Once a real response comes back in the Playground for a given model,
   your account can invoke that same model via the API.

Then:

```bash
pip install boto3 pandas pyarrow
python3 ai_integration/bedrock_insights.py \
  --bucket "$BUCKET_NAME" \
  --region "$AWS_REGION"
```

This reads both Parquet outputs directly from S3 and asks Claude (via
Bedrock) to produce a short, store-by-store operational brief grouped by
likely root cause, ending in a ranked action list.

**If it errors**, the two error types mean different things:

- `AccessDeniedException` — your account has IAM permission to call
  Bedrock, but hasn't been granted entitlement to *that specific model*.
  Go do the Playground step above for that model.
- `ResourceNotFoundException` — wrong ID for this region, or the model
  needs to be invoked through a cross-region **inference profile** (an ID
  prefixed `us.`/`eu.`/`global.`) rather than the bare model ID.

Either way, find out what's actually usable in your account/region rather
than guessing IDs:

```bash
aws bedrock list-foundation-models --region "$AWS_REGION" \
  --by-provider anthropic --query 'modelSummaries[].modelId'

aws bedrock list-inference-profiles --region "$AWS_REGION" \
  --query 'inferenceProfileSummaries[].inferenceProfileId'

python3 ai_integration/bedrock_insights.py \
  --bucket "$BUCKET_NAME" --region "$AWS_REGION" \
  --model-id <id-from-above>
```

### 8. Ask questions in plain English (natural-language-to-SQL over Athena)

`ai_integration/athena_nl_query.py` takes a question, asks Bedrock to write
the Athena SQL for it against the real Glue Data Catalog schema, actually
runs the query, then asks Bedrock again to turn the result rows into a
plain-English answer. Unlike `bedrock_insights.py` (which only sees
pre-flagged rows), this can query the full tables.

```bash
python3 ai_integration/athena_nl_query.py \
  --database rag_restaurant_foot_traffic_db \
  --athena-output "s3://$BUCKET_NAME/athena-results/" \
  --region "$AWS_REGION" \
  "Which stores had the best sell on July 4th?"
```

It: (1) sends your question + the real table schema to Bedrock and gets back
SQL, (2) runs that SQL through Athena for real, (3) sends the result rows
back to Bedrock to phrase a plain-English answer — printing all three stages
so you can verify what it actually queried, not just trust the final answer.
Try it once your Glue jobs + crawler have already run (steps 5–6), since it
needs `conversion_rate` and `holiday_anomalies` populated in the Data
Catalog.

More questions to try:

**Conversion rate / operational issues** (uses the `conversion_rate` table)
```bash
python3 ai_integration/athena_nl_query.py \
  --database rag_restaurant_foot_traffic_db --athena-output "s3://$BUCKET_NAME/athena-results/" --region "$AWS_REGION" \
  "Which stores have an operational issue — high traffic but low conversion?"
```
- "Show me every store/daypart flagged as a conversion problem, worst first."
- "Which daypart has the most conversion issues across all stores?"
- "Compare S007's conversion rate to its region average — how bad is it?"
- "Which stores are underperforming purely due to low demand, not staffing?"
- "What's the average conversion rate by region?"
- "Which region has the healthiest lunch conversion rate?"

**Holiday / anomaly detection** (uses the `holiday_anomalies` table)
- "Which stores had the worst July 4th anomaly?"
- "Which store looked closed on a holiday based on traffic data?"
- "List every negative anomaly, sorted by how extreme the z-score is."
- "Did any store see an unexpected local-event traffic spike?"
- "What's the expected traffic deviation for suburban stores on fireworks holidays, and which stores broke that pattern?"
- "Show all anomalies for Thanksgiving across every store."
- "Which region reacts most differently to holidays compared to its normal pattern?"

**Cross-cutting**
- "Give me a one-line status for every store: any conversion or holiday issues?"
- "Which store needs the most attention this month, combining both conversion and holiday signals?"

A few of these (S007's staffing penalty, S003's July 4th closure, S002's
local-event spike) are the specific scenarios seeded into
`data/generate_sample_data.py`, so they're good ones to sanity-check the
answer actually matches what you'd expect.

The script refuses off-topic questions (e.g. "what is the capital of
Kansas?") rather than answering from the model's general knowledge — it's
instructed to only use the schema above, and as a backstop it also checks
the generated SQL actually references `conversion_rate` or
`holiday_anomalies` before running anything through Athena.

### 9. Clean up

```bash
aws s3 rm "s3://$BUCKET_NAME" --recursive
aws cloudformation delete-stack --stack-name rag-restaurant-foot-traffic --region "$AWS_REGION"
```

## Notes

- This is a sample/demo project, not production-hardened: no CI/CD, no
  automated tests on the Glue jobs, a single IAM role rather than
  least-privilege per job, and job bookmarks are disabled for simplicity
  (each run reprocesses all input). It's structured so each of those is a
  clear, isolated next step rather than a rewrite.
- AWS Glue always Scala-*compiles* whatever `ScriptLocation` points to, even
  for a precompiled-jar workflow — so it can't point at the jar itself
  (Glue will try to parse the binary as source and fail with a decode
  error). Instead `ScriptLocation` points at `infra/placeholder.scala` (an
  unused no-op), the real jar is attached via `--extra-jars`, and
  `--class` tells Glue which class in that jar to actually run.
- The crawler is given two separate `S3Targets` (`processed/conversion_rate/`
  and `processed/holiday_anomalies/`) rather than one target at the shared
  `processed/` prefix — a single shared target makes the crawler merge both
  jobs' output into one table instead of the two (`conversion_rate`,
  `holiday_anomalies`) the example Athena queries expect.
- `ai_integration/bedrock_insights.py` reads S3 via PyArrow's built-in
  `S3FileSystem` rather than `pandas.read_parquet("s3://...")`, which needs
  `s3fs`/`fsspec` installed and working correctly to resolve the `s3://`
  scheme — on newer Python versions that dependency can silently fail and
  make pandas treat the path as local, producing a confusing
  `FileNotFoundError`. Going through PyArrow directly avoids that extra
  dependency entirely.
- Anthropic model IDs on Bedrock change over time (new versions ship, old
  ones retire), and newer ones often require a cross-region **inference
  profile** ID (`us.`/`eu.`/`global.` prefix) instead of the bare model ID.
  `--model-id` is fully overridable for this reason — see step 7 above if
  the checked-in default has gone stale by the time you run this.
