#!/usr/bin/env bash
# Experiment: runs all four pipelines with the SAME batch size and the same result database,
# then checks that the stored results are identical and prints the runtime comparison.
#   bash scripts/run_all_pipelines.sh [batch_size] [mysql|postgresql|both]
# Without the second argument the [database] target of config/config.ini is used.
set -euo pipefail
cd "$(dirname "$0")/.."
BATCH="${1:-100000}"
DB="${2:-}"
DBARG=()
[ -n "$DB" ] && DBARG=(--db "$DB")
for p in mapreduce pig hive mongodb; do
  echo "================ $p (batch size $BATCH${DB:+, database $DB}) ================"
  python3 etl.py --pipeline "$p" --batch-size "$BATCH" "${DBARG[@]}" --no-report
done
case "$DB" in
  both)
    for d in mysql postgresql; do
      python3 tools/compare_runs.py --db "$d" --batch-size "$BATCH"
      python3 report.py --db "$d" --compare --batch-size "$BATCH"
    done
    python3 tools/compare_runs.py --across-db --batch-size "$BATCH" ;;
  mysql|postgresql)
    python3 tools/compare_runs.py --db "$DB" --batch-size "$BATCH"
    python3 report.py --db "$DB" --compare --batch-size "$BATCH" ;;
  *)
    python3 tools/compare_runs.py --batch-size "$BATCH"
    python3 report.py --compare --batch-size "$BATCH" ;;
esac
