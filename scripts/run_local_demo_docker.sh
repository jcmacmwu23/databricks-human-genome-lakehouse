#!/usr/bin/env bash
# Run the local demo in the user's existing PySpark practice image.
set -euo pipefail

project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

docker run --rm \
  --entrypoint python \
  --mount "type=bind,source=${project_dir},target=/workspace" \
  --workdir /workspace \
  jupyterlab:4.0.2-spark-3.4.1 \
  scripts/run_local_demo.py \
  --input data/sample/cohort.vcf \
  --output local_output
