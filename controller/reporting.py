"""Read-side helpers shared by the CLI report (report.py) and the Streamlit UI (app.py)."""
from __future__ import annotations

from .mysql_store import MySQLStore

QUERY_NAMES = {
    "q1": "Q1 Daily Traffic Summary",
    "q2": "Q2 Top Requested Resources",
    "q3": "Q3 Hourly Error Analysis",
}

Q_SQL = {
    "q1": ("SELECT batch_id, log_date, status_code, request_count, total_bytes "
           "FROM q1_daily_traffic WHERE run_id=%s AND result_scope=%s {batch} "
           "ORDER BY batch_id, log_date, status_code"),
    "q2": ("SELECT batch_id, rank_no, resource_path, request_count, total_bytes, distinct_host_count "
           "FROM q2_top_resources WHERE run_id=%s AND result_scope=%s {batch} "
           "ORDER BY batch_id, rank_no"),
    "q3": ("SELECT batch_id, log_date, log_hour, error_request_count, total_request_count, "
           "error_rate, distinct_error_hosts "
           "FROM q3_hourly_errors WHERE run_id=%s AND result_scope=%s {batch} "
           "ORDER BY batch_id, log_date, log_hour"),
}


def list_runs(store: MySQLStore, limit: int = 50) -> list[dict]:
    return store.query("SELECT * FROM v_run_summary ORDER BY started_at DESC LIMIT %s", (limit,))


def resolve_run_id(store: MySQLStore, run_id: str | None, pipeline: str | None) -> str | None:
    if run_id:
        return run_id
    sql = "SELECT run_id FROM etl_runs WHERE status='SUCCESS'"
    args: tuple = ()
    if pipeline:
        sql += " AND pipeline=%s"
        args = (pipeline,)
    rows = store.query(sql + " ORDER BY started_at DESC LIMIT 1", args)
    return rows[0]["run_id"] if rows else None


def get_run(store: MySQLStore, run_id: str) -> dict | None:
    rows = store.query("SELECT * FROM etl_runs WHERE run_id=%s", (run_id,))
    return rows[0] if rows else None


def get_batches(store: MySQLStore, run_id: str) -> list[dict]:
    return store.query("SELECT batch_id, record_count, malformed_count FROM run_batches "
                       "WHERE run_id=%s ORDER BY batch_id", (run_id,))


def get_query(store: MySQLStore, run_id: str, q: str, scope: str = "FINAL",
              batch_id: int | None = None) -> list[dict]:
    batch = "AND batch_id=%s" if batch_id is not None else ""
    args = (run_id, scope) + ((batch_id,) if batch_id is not None else ())
    return store.query(Q_SQL[q].format(batch=batch), args)


def latest_per_pipeline(store: MySQLStore, batch_size: int | None = None) -> list[dict]:
    sql = ("SELECT r.* FROM etl_runs r JOIN (SELECT pipeline, MAX(started_at) m FROM etl_runs "
           "WHERE status='SUCCESS' {bs} GROUP BY pipeline) x "
           "ON r.pipeline=x.pipeline AND r.started_at=x.m WHERE r.status='SUCCESS' ORDER BY r.pipeline")
    if batch_size:
        return store.query(sql.format(bs="AND batch_size=%s"), (batch_size,))
    return store.query(sql.format(bs=""))
