#!/usr/bin/env bash
# Compiles the Scala Glue jobs into a fat jar using AWS's official
# aws-glue-libs Docker image, which has GlueContext/DynamicFrame/Spark on
# its classpath (these aren't published to Maven Central).
set -euo pipefail

cd "$(dirname "$0")/../glue_jobs"

# The aws-glue-libs image is only published for linux/amd64. On Apple
# Silicon (or any arm64 host) Docker must emulate it; --platform forces
# that instead of silently trying (and failing) to run amd64 binaries
# natively, which is what produces "cannot execute binary file".
docker run --rm \
  --platform linux/amd64 \
  -v "$(pwd)":/home/glue_user/workspace \
  -w /home/glue_user/workspace \
  public.ecr.aws/glue/aws-glue-libs:glue_libs_4.0.0_image_01 \
  bash -c "sbt assembly"

echo "Built: glue_jobs/target/scala-2.12/rag-restaurant-glue-jobs.jar"
