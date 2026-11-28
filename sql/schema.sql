-- =====================================================================
-- Relational reporting schema for the multi-pipeline NASA log ETL tool
-- Target: MySQL 8.x.  Database name is configurable (default nasa_etl).
-- Every result row carries pipeline, run_id, batch_id and executed_at.
-- =====================================================================

CREATE DATABASE IF NOT EXISTS nasa_etl CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
USE nasa_etl;

-- One row per execution of the tool.
CREATE TABLE IF NOT EXISTS etl_runs (
    run_id             VARCHAR(64)  NOT NULL,
    pipeline           VARCHAR(16)  NOT NULL,            -- pig | mapreduce | mongodb | hive
    status             VARCHAR(16)  NOT NULL,            -- SUCCESS | FAILED
    batch_size         INT          NOT NULL,            -- configured records per batch
    num_batches        INT          NOT NULL,            -- non-empty batches
    avg_batch_size     DOUBLE       NOT NULL,            -- total_records / num_batches
    total_records      BIGINT       NOT NULL,            -- input log records processed
    valid_records      BIGINT       NOT NULL,
    malformed_records  BIGINT       NOT NULL,
    runtime_seconds    DOUBLE       NULL,                -- read-start .. MySQL commit
    started_at         DATETIME(3)  NOT NULL,            -- time of execution
    finished_at        DATETIME(3)  NULL,
    input_files        VARCHAR(1024) NOT NULL,
    engine_details     TEXT         NULL,                -- per-step timings (JSON)
    PRIMARY KEY (run_id),
    KEY idx_runs_pipeline (pipeline, started_at)
) ENGINE=InnoDB;

-- One row per batch of a run.
CREATE TABLE IF NOT EXISTS run_batches (
    run_id           VARCHAR(64) NOT NULL,
    pipeline         VARCHAR(16) NOT NULL,
    batch_id         INT         NOT NULL,               -- 1, 2, 3, ...
    record_count     INT         NOT NULL,               -- records in this batch (<= batch_size)
    malformed_count  INT         NOT NULL,               -- counted by the engine
    executed_at      DATETIME(3) NOT NULL,
    PRIMARY KEY (run_id, batch_id),
    CONSTRAINT fk_batches_run FOREIGN KEY (run_id) REFERENCES etl_runs(run_id) ON DELETE CASCADE
) ENGINE=InnoDB;

-- Q1: Daily Traffic Summary
CREATE TABLE IF NOT EXISTS q1_daily_traffic (
    id             BIGINT       NOT NULL AUTO_INCREMENT,
    run_id         VARCHAR(64)  NOT NULL,
    pipeline       VARCHAR(16)  NOT NULL,
    batch_id       INT          NOT NULL,   -- BATCH: that batch; FINAL: last batch (covers 1..batch_id)
    result_scope   ENUM('BATCH','FINAL') NOT NULL,
    executed_at    DATETIME(3)  NOT NULL,
    log_date       DATE         NOT NULL,
    status_code    SMALLINT     NOT NULL,
    request_count  BIGINT       NOT NULL,
    total_bytes    BIGINT       NOT NULL,
    PRIMARY KEY (id),
    KEY idx_q1_run (run_id, result_scope, log_date, status_code),
    CONSTRAINT fk_q1_run FOREIGN KEY (run_id) REFERENCES etl_runs(run_id) ON DELETE CASCADE
) ENGINE=InnoDB;

-- Q2: Top Requested Resources
CREATE TABLE IF NOT EXISTS q2_top_resources (
    id                   BIGINT       NOT NULL AUTO_INCREMENT,
    run_id               VARCHAR(64)  NOT NULL,
    pipeline             VARCHAR(16)  NOT NULL,
    batch_id             INT          NOT NULL,
    result_scope         ENUM('BATCH','FINAL') NOT NULL,
    executed_at          DATETIME(3)  NOT NULL,
    rank_no              INT          NOT NULL,   -- 1..20 (request_count desc, resource_path asc)
    resource_path        VARCHAR(2048) NOT NULL,
    request_count        BIGINT       NOT NULL,
    total_bytes          BIGINT       NOT NULL,
    distinct_host_count  BIGINT       NOT NULL,
    PRIMARY KEY (id),
    KEY idx_q2_run (run_id, result_scope, batch_id, rank_no),
    CONSTRAINT fk_q2_run FOREIGN KEY (run_id) REFERENCES etl_runs(run_id) ON DELETE CASCADE
) ENGINE=InnoDB;

-- Q3: Hourly Error Analysis
CREATE TABLE IF NOT EXISTS q3_hourly_errors (
    id                    BIGINT       NOT NULL AUTO_INCREMENT,
    run_id                VARCHAR(64)  NOT NULL,
    pipeline              VARCHAR(16)  NOT NULL,
    batch_id              INT          NOT NULL,
    result_scope          ENUM('BATCH','FINAL') NOT NULL,
    executed_at           DATETIME(3)  NOT NULL,
    log_date              DATE         NOT NULL,
    log_hour              TINYINT      NOT NULL,
    error_request_count   BIGINT       NOT NULL,
    total_request_count   BIGINT       NOT NULL,
    error_rate            DOUBLE       NOT NULL,
    distinct_error_hosts  BIGINT       NOT NULL,
    PRIMARY KEY (id),
    KEY idx_q3_run (run_id, result_scope, log_date, log_hour),
    CONSTRAINT fk_q3_run FOREIGN KEY (run_id) REFERENCES etl_runs(run_id) ON DELETE CASCADE
) ENGINE=InnoDB;

-- Convenience view: one line per run with its execution metadata.
CREATE OR REPLACE VIEW v_run_summary AS
SELECT r.run_id, r.pipeline, r.status, r.started_at, r.runtime_seconds,
       r.batch_size, r.num_batches, r.avg_batch_size,
       r.total_records, r.valid_records, r.malformed_records,
       (SELECT COUNT(*) FROM q1_daily_traffic q WHERE q.run_id = r.run_id AND q.result_scope='FINAL') AS q1_rows,
       (SELECT COUNT(*) FROM q2_top_resources q WHERE q.run_id = r.run_id AND q.result_scope='FINAL') AS q2_rows,
       (SELECT COUNT(*) FROM q3_hourly_errors q WHERE q.run_id = r.run_id AND q.result_scope='FINAL') AS q3_rows
FROM etl_runs r;
