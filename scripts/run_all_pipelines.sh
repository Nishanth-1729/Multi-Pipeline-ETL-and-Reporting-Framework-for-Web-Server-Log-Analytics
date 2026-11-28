#!/usr/bin/env bash
# Experiment: runs all four pipelines with the SAME batch size, then checks that the stored
# results are identical and prints the runtime comparison.
#   bash scripts/run_all_pipelines.sh [batch_size]
set -euo pipefail
cd "$(dirname "$0")/.."
BATCH="${1:-100000}"
for p in mapreduce pig hive mongodb; do
  echo "================ $p (batch size $BATCH) ================"
  python3 etl.py --pipeline "$p" --batch-size "$BATCH" --no-report
done
python3 tools/compare_runs.py --batch-size "$BATCH"
python3 report.py --compare --batch-size "$BATCH"
