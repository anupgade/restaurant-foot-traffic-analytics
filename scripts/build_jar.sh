#!/usr/bin/env bash
# Compiles the Scala Glue jobs into a fat jar using a local sbt install.
# The Glue/Spark libraries needed at compile time (GlueContext, DynamicFrame,
# Job, ...) are resolved from AWS's public artifact repo - see build.sbt -
# so no Docker is required.
set -euo pipefail

if ! command -v sbt >/dev/null 2>&1; then
  echo "sbt not found. Install it first:"
  echo "  macOS:   brew install sbt"
  echo "  Linux:   https://www.scala-sbt.org/download.html"
  echo "  Windows: https://www.scala-sbt.org/download.html"
  echo ""
  echo "Alternatively, build inside AWS's aws-glue-libs Docker image (works"
  echo "on any OS, but is amd64-only - on Apple Silicon/arm64 hosts Docker's"
  echo "emulation can be unstable for a JVM build):"
  echo "  docker run --rm --platform linux/amd64 \\"
  echo "    -v \"\$(pwd)/glue_jobs\":/home/glue_user/workspace \\"
  echo "    -w /home/glue_user/workspace \\"
  echo "    public.ecr.aws/glue/aws-glue-libs:glue_libs_4.0.0_image_01 \\"
  echo "    bash -c \"sbt assembly\""
  exit 1
fi

cd "$(dirname "$0")/../glue_jobs"
sbt assembly

echo "Built: glue_jobs/target/scala-2.12/rag-restaurant-glue-jobs.jar"
