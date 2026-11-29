# Relational database: schema and load scripts

| File | Role |
|---|---|
| `schema.sql` | MySQL DDL of the reporting database: `etl_runs`, `run_batches`, `q1_daily_traffic`, `q2_top_resources`, `q3_hourly_errors` and the view `v_run_summary` |
| `schema_postgresql.sql` | PostgreSQL DDL: the same tables and columns. Only the type names differ (`BIGSERIAL`, `DOUBLE PRECISION`, `TIMESTAMP(3)`, `CHECK` instead of `ENUM`) |
| `../controller/stores.py` | **Load script** (MySQL and PostgreSQL). `ensure_schema()` applies `schema.sql`. `save_run()` inserts a run's metadata, batch rows and Q1–Q3 rows in **one transaction**. `finish_run()` records the runtime after the commit |
| `../controller/runner.py` | Calls the loader at the end of every run and validates the engine output first (per-batch record counts, Q2 ranking) |
| `verify_results.sql` | Ready-made queries for inspecting the loaded results (for example during the demo) |
| `verify_results_postgresql.sql` | The same queries for PostgreSQL (`psql -h localhost -U etl -d nasa_etl -f sql/verify_results_postgresql.sql`) |

## Create the schema

```bash
python3 etl.py --init-db --db both       # uses [mysql] and [postgresql] of config/config.ini
# or directly:
mysql -u etl -p < sql/schema.sql
psql -h localhost -U etl -d nasa_etl -f sql/schema_postgresql.sql
```

## How a run is loaded

1. The engine finishes. The controller reads its output (`stats`, `q1`, `q2`, `q3`).
2. The controller checks that every batch's record count reported by the engine equals the
   number of records it staged.
3. In one transaction per target database (MySQL, PostgreSQL, or both with `--db both`):
   * one `etl_runs` row: pipeline, run_id, batch_size, num_batches, avg_batch_size,
     total, valid and malformed records, `started_at` (time of execution);
   * one `run_batches` row per batch (batch_id, record_count, malformed_count);
   * Q1–Q3 rows, each tagged with `pipeline`, `run_id`, `batch_id`, `result_scope`
     (`FINAL` or `BATCH`) and `executed_at`.
4. After the commit, `runtime_seconds` and `finished_at` are written. The runtime covers
   everything from reading the input until this commit.

`FINAL` rows hold the query answer over all batches and carry `batch_id` = last batch.
`BATCH` rows hold the same query computed inside one batch.

## Inspect the results

```bash
mysql -u etl -p nasa_etl < sql/verify_results.sql
```
