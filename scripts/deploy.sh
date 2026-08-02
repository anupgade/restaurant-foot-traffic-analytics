#!/usr/bin/env bash
# End-to-end deploy: CloudFormation stack, sample data + jar upload.
# Usage: ./scripts/deploy.sh <bucket-name> [aws-region] [stack-name]
set -euo pipefail

BUCKET_NAME="${1:?Usage: deploy.sh <bucket-name> [region] [stack-name]}"
REGION="${2:-us-east-1}"
STACK_NAME="${3:-rag-restaurant-foot-traffic}"

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"

echo "==> Deploying CloudFormation stack: ${STACK_NAME}"
aws cloudformation deploy \
  --region "${REGION}" \
  --stack-name "${STACK_NAME}" \
  --template-file "${ROOT_DIR}/infra/glue-pipeline.yaml" \
  --parameter-overrides BucketName="${BUCKET_NAME}" \
  --capabilities CAPABILITY_NAMED_IAM

if [ ! -f "${ROOT_DIR}/glue_jobs/target/scala-2.12/rag-restaurant-glue-jobs.jar" ]; then
  echo "==> Jar not found, building it first"
  "${ROOT_DIR}/scripts/build_jar.sh"
fi

echo "==> Uploading Glue job jar and placeholder script"
aws s3 cp \
  "${ROOT_DIR}/glue_jobs/target/scala-2.12/rag-restaurant-glue-jobs.jar" \
  "s3://${BUCKET_NAME}/scripts/rag-restaurant-glue-jobs.jar" \
  --region "${REGION}"
aws s3 cp \
  "${ROOT_DIR}/infra/placeholder.scala" \
  "s3://${BUCKET_NAME}/scripts/placeholder.scala" \
  --region "${REGION}"

if [ ! -d "${ROOT_DIR}/sample_data" ]; then
  echo "==> Generating sample data"
  python3 "${ROOT_DIR}/data/generate_sample_data.py" --out-dir "${ROOT_DIR}/sample_data" --days 120
fi

echo "==> Uploading sample data to raw/"
aws s3 cp "${ROOT_DIR}/sample_data/" "s3://${BUCKET_NAME}/raw/" --recursive --region "${REGION}"

echo "==> Done. Next: run the Glue jobs (see README.md step 5)."
