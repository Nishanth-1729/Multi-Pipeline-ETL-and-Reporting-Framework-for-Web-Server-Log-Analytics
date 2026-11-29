-- Queries for inspecting the loaded results.
--   PostgreSQL version:  psql -h localhost -U etl -d nasa_etl -f sql/verify_results_postgresql.sql

-- 1. All runs with their execution metadata.
SELECT run_id, pipeline, status, started_at, ROUND(runtime_seconds::numeric, 2) AS runtime_s,
       batch_size, num_batches, ROUND(avg_batch_size::numeric, 2) AS avg_batch_size,
       total_records, valid_records, malformed_records
FROM etl_runs
ORDER BY started_at;

-- 2. Batches of the latest run (IDs start at 1, the last batch may be smaller).
SELECT b.run_id, b.batch_id, b.record_count, b.malformed_count
FROM run_batches b
WHERE b.run_id = (SELECT run_id FROM etl_runs WHERE status = 'SUCCESS' ORDER BY started_at DESC LIMIT 1)
ORDER BY b.batch_id;

-- 3. Q2 (FINAL) of the latest run of every pipeline: should be identical across pipelines.
SELECT q.pipeline, q.rank_no, q.resource_path, q.request_count, q.total_bytes, q.distinct_host_count
FROM q2_top_resources q
JOIN (SELECT pipeline, MAX(started_at) AS m FROM etl_runs WHERE status = 'SUCCESS' GROUP BY pipeline) l
  ON l.pipeline = q.pipeline
JOIN etl_runs r ON r.run_id = q.run_id AND r.started_at = l.m
WHERE q.result_scope = 'FINAL' AND q.rank_no <= 5
ORDER BY q.rank_no, q.pipeline;

-- 4. Consistency check: Q1 FINAL request totals must equal the valid records of the run.
SELECT r.run_id, r.pipeline, r.valid_records, SUM(q.request_count) AS q1_total,
       r.valid_records = SUM(q.request_count) AS consistent
FROM etl_runs r
JOIN q1_daily_traffic q ON q.run_id = r.run_id AND q.result_scope = 'FINAL'
WHERE r.status = 'SUCCESS'
GROUP BY r.run_id, r.pipeline, r.valid_records
ORDER BY r.started_at;

-- 5. Q3 (FINAL): the 10 hours with the highest error rate, latest MapReduce run.
SELECT log_date, log_hour, error_request_count, total_request_count,
       ROUND(error_rate::numeric, 4) AS error_rate, distinct_error_hosts
FROM q3_hourly_errors
WHERE result_scope = 'FINAL'
  AND run_id = (SELECT run_id FROM etl_runs WHERE pipeline = 'mapreduce' AND status = 'SUCCESS'
                ORDER BY started_at DESC LIMIT 1)
ORDER BY error_rate DESC
LIMIT 10;
