-- =====================================================================
-- Relational reporting schema, PostgreSQL version (16.x).
-- Same tables, columns and semantics as sql/schema.sql (MySQL). Only the type names differ:
--   AUTO_INCREMENT -> BIGSERIAL, DOUBLE -> DOUBLE PRECISION, DATETIME(3) -> TIMESTAMP(3),
--   ENUM('BATCH','FINAL') -> VARCHAR + CHECK, TINYINT -> SMALLINT.
-- The database itself is created once by an administrator:
--   CREATE DATABASE nasa_etl OWNER etl
-- =====================================================================

CREATE TABLE IF NOT EXISTS etl_runs (
    run_id             VARCHAR(64)      NOT NULL PRIMARY KEY,
    pipeline           VARCHAR(16)      NOT NULL,
    status             VARCHAR(16)      NOT NULL,
    batch_size         INTEGER          NOT NULL,
    num_batches        INTEGER          NOT NULL,
    avg_batch_size     DOUBLE PRECISION NOT NULL,
    total_records      BIGINT           NOT NULL,
    valid_records      BIGINT           NOT NULL,
    malformed_records  BIGINT           NOT NULL,
    runtime_seconds    DOUBLE PRECISION NULL,
    started_at         TIMESTAMP(3)     NOT NULL,
    finished_at        TIMESTAMP(3)     NULL,
    input_files        VARCHAR(1024)    NOT NULL,
    engine_details     TEXT             NULL
);
CREATE INDEX IF NOT EXISTS idx_runs_pipeline ON etl_runs (pipeline, started_at);

CREATE TABLE IF NOT EXISTS run_batches (
    run_id           VARCHAR(64)  NOT NULL REFERENCES etl_runs(run_id) ON DELETE CASCADE,
    pipeline         VARCHAR(16)  NOT NULL,
    batch_id         INTEGER      NOT NULL,
    record_count     INTEGER      NOT NULL,
    malformed_count  INTEGER      NOT NULL,
    executed_at      TIMESTAMP(3) NOT NULL,
    PRIMARY KEY (run_id, batch_id)
);

CREATE TABLE IF NOT EXISTS q1_daily_traffic (
    id             BIGSERIAL    PRIMARY KEY,
    run_id         VARCHAR(64)  NOT NULL REFERENCES etl_runs(run_id) ON DELETE CASCADE,
    pipeline       VARCHAR(16)  NOT NULL,
    batch_id       INTEGER      NOT NULL,
    result_scope   VARCHAR(5)   NOT NULL CHECK (result_scope IN ('BATCH', 'FINAL')),
    executed_at    TIMESTAMP(3) NOT NULL,
    log_date       DATE         NOT NULL,
    status_code    SMALLINT     NOT NULL,
    request_count  BIGINT       NOT NULL,
    total_bytes    BIGINT       NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_q1_run ON q1_daily_traffic (run_id, result_scope, log_date, status_code);

CREATE TABLE IF NOT EXISTS q2_top_resources (
    id                   BIGSERIAL     PRIMARY KEY,
    run_id               VARCHAR(64)   NOT NULL REFERENCES etl_runs(run_id) ON DELETE CASCADE,
    pipeline             VARCHAR(16)   NOT NULL,
    batch_id             INTEGER       NOT NULL,
    result_scope         VARCHAR(5)    NOT NULL CHECK (result_scope IN ('BATCH', 'FINAL')),
    executed_at          TIMESTAMP(3)  NOT NULL,
    rank_no              INTEGER       NOT NULL,
    resource_path        VARCHAR(2048) NOT NULL,
    request_count        BIGINT        NOT NULL,
    total_bytes          BIGINT        NOT NULL,
    distinct_host_count  BIGINT        NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_q2_run ON q2_top_resources (run_id, result_scope, batch_id, rank_no);

CREATE TABLE IF NOT EXISTS q3_hourly_errors (
    id                    BIGSERIAL        PRIMARY KEY,
    run_id                VARCHAR(64)      NOT NULL REFERENCES etl_runs(run_id) ON DELETE CASCADE,
    pipeline              VARCHAR(16)      NOT NULL,
    batch_id              INTEGER          NOT NULL,
    result_scope          VARCHAR(5)       NOT NULL CHECK (result_scope IN ('BATCH', 'FINAL')),
    executed_at           TIMESTAMP(3)     NOT NULL,
    log_date              DATE             NOT NULL,
    log_hour              SMALLINT         NOT NULL,
    error_request_count   BIGINT           NOT NULL,
    total_request_count   BIGINT           NOT NULL,
    error_rate            DOUBLE PRECISION NOT NULL,
    distinct_error_hosts  BIGINT           NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_q3_run ON q3_hourly_errors (run_id, result_scope, log_date, log_hour);

CREATE OR REPLACE VIEW v_run_summary AS
SELECT r.run_id, r.pipeline, r.status, r.started_at, r.runtime_seconds,
       r.batch_size, r.num_batches, r.avg_batch_size,
       r.total_records, r.valid_records, r.malformed_records,
       (SELECT COUNT(*) FROM q1_daily_traffic q WHERE q.run_id = r.run_id AND q.result_scope = 'FINAL') AS q1_rows,
       (SELECT COUNT(*) FROM q2_top_resources q WHERE q.run_id = r.run_id AND q.result_scope = 'FINAL') AS q2_rows,
       (SELECT COUNT(*) FROM q3_hourly_errors q WHERE q.run_id = r.run_id AND q.result_scope = 'FINAL') AS q3_rows
FROM etl_runs r;
