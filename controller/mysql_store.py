"""MySQL schema management, result loading and read access for reporting."""
from __future__ import annotations

import json
import re
from datetime import datetime

import pymysql

from .config import PROJECT_ROOT

SCHEMA_FILE = PROJECT_ROOT / "sql" / "schema.sql"


class MySQLStore:
    def __init__(self, mysql_cfg: dict):
        self.cfg = mysql_cfg
        self.db = mysql_cfg["database"]
        if not re.fullmatch(r"[A-Za-z0-9_]+", self.db):
            raise ValueError(f"invalid MySQL database name: {self.db!r}")
        self.conn = None

    # ------------------------------------------------------------------ connection
    def connect(self) -> "MySQLStore":
        base = dict(host=self.cfg["host"], port=int(self.cfg["port"]), user=self.cfg["user"],
                    password=self.cfg["password"], charset="utf8mb4", autocommit=False)
        try:
            conn = pymysql.connect(**base)
        except pymysql.err.OperationalError as e:
            raise SystemExit(f"Cannot connect to MySQL as '{self.cfg['user']}'@{self.cfg['host']}: {e}\n"
                             f"Check the [mysql] section of config/config.ini.") from e
        with conn.cursor() as cur:
            cur.execute(f"CREATE DATABASE IF NOT EXISTS `{self.db}` "
                        f"CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        conn.select_db(self.db)
        self.conn = conn
        return self

    def close(self) -> None:
        if self.conn:
            self.conn.close()
            self.conn = None

    def ensure_schema(self) -> None:
        sql = SCHEMA_FILE.read_text(encoding="utf-8")
        sql = re.sub(r"--[^\n]*", "", sql)
        with self.conn.cursor() as cur:
            for stmt in (s.strip() for s in sql.split(";")):
                if not stmt or re.match(r"(?is)^(CREATE DATABASE|USE)\b", stmt):
                    continue
                cur.execute(stmt)
        self.conn.commit()

    # ------------------------------------------------------------------ loading
    def save_run(self, meta: dict, batches: list[tuple[int, int, int]], results: dict) -> None:
        """Loads one run (metadata, batches, Q1-Q3) in a single transaction."""
        run_id, pipeline, ts = meta["run_id"], meta["pipeline"], meta["started_at"]
        final_batch = meta["num_batches"]

        def bid(scope, b):
            return final_batch if scope == "FINAL" else b

        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO etl_runs (run_id, pipeline, status, batch_size, num_batches, avg_batch_size,"
                " total_records, valid_records, malformed_records, runtime_seconds, started_at,"
                " finished_at, input_files, engine_details)"
                " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,NULL,%s,NULL,%s,%s)",
                (run_id, pipeline, meta["status"], meta["batch_size"], meta["num_batches"],
                 meta["avg_batch_size"], meta["total_records"], meta["valid_records"],
                 meta["malformed_records"], ts, meta["input_files"],
                 json.dumps(meta.get("engine_details", {}))))
            cur.executemany(
                "INSERT INTO run_batches (run_id, pipeline, batch_id, record_count, malformed_count,"
                " executed_at) VALUES (%s,%s,%s,%s,%s,%s)",
                [(run_id, pipeline, b, n, m, ts) for b, n, m in batches])
            cur.executemany(
                "INSERT INTO q1_daily_traffic (run_id, pipeline, batch_id, result_scope, executed_at,"
                " log_date, status_code, request_count, total_bytes) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                [(run_id, pipeline, bid(s, b), s, ts, d, st, c, by) for s, b, d, st, c, by in results["q1"]])
            cur.executemany(
                "INSERT INTO q2_top_resources (run_id, pipeline, batch_id, result_scope, executed_at,"
                " rank_no, resource_path, request_count, total_bytes, distinct_host_count)"
                " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                [(run_id, pipeline, bid(s, b), s, ts, rk, p, c, by, h)
                 for s, b, rk, p, c, by, h in results["q2_ranked"]])
            cur.executemany(
                "INSERT INTO q3_hourly_errors (run_id, pipeline, batch_id, result_scope, executed_at,"
                " log_date, log_hour, error_request_count, total_request_count, error_rate,"
                " distinct_error_hosts) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                [(run_id, pipeline, bid(s, b), s, ts, d, hr, e, t, r, eh)
                 for s, b, d, hr, e, t, r, eh in results["q3"]])
        self.conn.commit()

    def finish_run(self, run_id: str, runtime_s: float, finished_at: datetime,
                   details: dict | None = None) -> None:
        with self.conn.cursor() as cur:
            cur.execute("UPDATE etl_runs SET runtime_seconds=%s, finished_at=%s,"
                        " engine_details=COALESCE(%s, engine_details) WHERE run_id=%s",
                        (runtime_s, finished_at, json.dumps(details) if details else None, run_id))
        self.conn.commit()

    def save_failed_run(self, meta: dict) -> None:
        try:
            self.conn.rollback()
            with self.conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO etl_runs (run_id, pipeline, status, batch_size, num_batches, avg_batch_size,"
                    " total_records, valid_records, malformed_records, runtime_seconds, started_at,"
                    " finished_at, input_files, engine_details)"
                    " VALUES (%s,%s,'FAILED',%s,0,0,0,0,0,%s,%s,%s,%s,%s)",
                    (meta["run_id"], meta["pipeline"], meta["batch_size"], meta.get("runtime_seconds"),
                     meta["started_at"], datetime.now(), meta["input_files"],
                     json.dumps({"error": meta.get("error", "")[:4000]})))
            self.conn.commit()
        except Exception:
            pass

    # ------------------------------------------------------------------ reading
    def query(self, sql: str, args=None) -> list[dict]:
        with self.conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(sql, args)
            return list(cur.fetchall())
