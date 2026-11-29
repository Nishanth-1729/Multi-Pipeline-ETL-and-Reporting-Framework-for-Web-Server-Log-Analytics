#!/usr/bin/env python3
"""
Reporting module: reads the stored results from MySQL and displays them together with
the execution metadata of a run (pipeline, query name, runtime, batch IDs, batch size,
average batch size, malformed-record count).

Examples
  python3 report.py                       # latest successful run
  python3 report.py --pipeline hive       # latest Hive run
  python3 report.py --run-id pig_20261129_101500 --rows 0     # all rows
  python3 report.py --run-id <id> --scope BATCH --batch 3      # per-batch results of batch 3
  python3 report.py --list                # all runs
  python3 report.py --compare             # latest run of every pipeline side by side
"""
from __future__ import annotations

import argparse
import json
import sys

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from controller.config import PIPELINE_LABELS, PIPELINES, load_config
from controller.stores import DB_LABELS, open_store, reader_db
from controller.reporting import (QUERY_NAMES, get_batches, get_query, get_run, latest_per_pipeline,
                                  list_runs, resolve_run_id)

console = Console()


PLAIN_INT_COLS = {"batch_id", "rank_no", "status_code", "log_hour"}


def _fmt(v, col: str = ""):
    if isinstance(v, float):
        return f"{v:.4f}"
    if isinstance(v, int):
        return str(v) if col in PLAIN_INT_COLS else f"{v:,}"
    return str(v)


def _table(title: str, rows: list[dict], cols: list[str], limit: int, caption: str = "") -> Table:
    t = Table(title=title, caption=caption, header_style="bold cyan", title_style="bold")
    for c in cols:
        t.add_column(c, justify="left" if c in ("resource_path", "log_date") else "right",
                     overflow="fold")
    shown = rows if limit == 0 else rows[:limit]
    for r in shown:
        t.add_row(*[_fmt(r[c], c) for c in cols])
    if limit and len(rows) > limit:
        t.caption = (caption + "  " if caption else "") + \
            f"showing {limit} of {len(rows)} rows (use --rows 0 for all)"
    return t


def render_run(cfg, run_id: str, rows: int = 25, scope: str = "FINAL", batch: int | None = None,
               show_batches: bool = True, db: str = "mysql") -> None:
    store = open_store(cfg, db)
    try:
        run = get_run(store, run_id)
        if not run:
            console.print(f"[red]Run {run_id} not found.[/red]")
            return
        batches = get_batches(store, run_id)
        details = json.loads(run["engine_details"] or "{}")
        ids = f"1..{run['num_batches']}" if run["num_batches"] else "-"
        meta = Table.grid(padding=(0, 2))
        meta.add_column(style="bold")
        meta.add_column()
        for k, v in [
            ("Run ID", run["run_id"]),
            ("Result database", f"{store.label} '{store.db}'"),
            ("Pipeline", f"{run['pipeline']}  ({PIPELINE_LABELS.get(run['pipeline'], '')})"),
            ("Status", run["status"]),
            ("Executed at", f"{run['started_at']}  ->  {run['finished_at']}"),
            ("Runtime", f"{run['runtime_seconds']:.3f} s  (input read -> database commit)"
                        if run["runtime_seconds"] is not None else "-"),
            ("Batch size", f"{run['batch_size']:,} records"),
            ("Batches", f"{run['num_batches']}  (batch IDs {ids})"),
            ("Average batch size", f"{run['avg_batch_size']:,.2f}  (= total records / non-empty batches)"),
            ("Records", f"{run['total_records']:,} total | {run['valid_records']:,} valid | "
                        f"{run['malformed_records']:,} malformed"),
            ("Input files", run["input_files"]),
            ("Step timings (s)", ", ".join(f"{k}={v}" for k, v in details.items() if v is not None)),
        ]:
            meta.add_row(k, str(v))
        console.print(Panel(meta, title="[bold]Execution metadata[/bold]", border_style="cyan"))

        if run["status"] != "SUCCESS":
            console.print(f"[red]This run failed:[/red] {details.get('error', '')[:2000]}")
            return

        if show_batches and batches:
            bt = Table(title="Batches", header_style="bold cyan")
            for c in ("batch_id", "record_count", "malformed_count"):
                bt.add_column(c, justify="right")
            for b in batches:
                bt.add_row(str(b["batch_id"]), f"{b['record_count']:,}", str(b["malformed_count"]))
            console.print(bt)

        scope_txt = ("FINAL (all batches, stored with batch_id = last batch)" if scope == "FINAL"
                     else f"BATCH {batch if batch is not None else '(all batches)'}")
        cols = {
            "q1": ["batch_id", "log_date", "status_code", "request_count", "total_bytes"],
            "q2": ["batch_id", "rank_no", "resource_path", "request_count", "total_bytes",
                   "distinct_host_count"],
            "q3": ["batch_id", "log_date", "log_hour", "error_request_count", "total_request_count",
                   "error_rate", "distinct_error_hosts"],
        }
        for q in ("q1", "q2", "q3"):
            data = get_query(store, run_id, q, scope, batch)
            title = (f"{QUERY_NAMES[q]}  |  pipeline={run['pipeline']}  run={run_id}  "
                     f"runtime={run['runtime_seconds']:.2f}s  batch_size={run['batch_size']:,}  "
                     f"avg_batch={run['avg_batch_size']:,.1f}")
            console.print(_table(title, data, cols[q], rows if q != "q2" else 0,
                                 caption=f"scope: {scope_txt}"))
    finally:
        store.close()


def render_list(cfg, db: str = "mysql") -> None:
    store = open_store(cfg, db)
    try:
        t = Table(title=f"ETL runs ({store.label})", header_style="bold cyan")
        for c in ("run_id", "pipeline", "status", "started_at", "runtime_s", "batch_size", "batches",
                  "avg_batch", "records", "malformed", "q1/q2/q3 rows"):
            t.add_column(c)
        for r in list_runs(store):
            t.add_row(r["run_id"], r["pipeline"], r["status"], str(r["started_at"]),
                      f"{r['runtime_seconds']:.2f}" if r["runtime_seconds"] is not None else "-",
                      f"{r['batch_size']:,}", str(r["num_batches"]), f"{r['avg_batch_size']:,.1f}",
                      f"{r['total_records']:,}", str(r["malformed_records"]),
                      f"{r['q1_rows']}/{r['q2_rows']}/{r['q3_rows']}")
        console.print(t)
    finally:
        store.close()


def render_compare(cfg, batch_size: int | None, db: str = "mysql") -> None:
    store = open_store(cfg, db)
    try:
        runs = latest_per_pipeline(store, batch_size)
        t = Table(title=f"Latest successful run per pipeline ({store.label})", header_style="bold cyan")
        for c in ("pipeline", "run_id", "batch_size", "batches", "avg_batch", "records", "malformed",
                  "runtime_s"):
            t.add_column(c, justify="right" if c not in ("pipeline", "run_id") else "left")
        for r in sorted(runs, key=lambda r: r["runtime_seconds"] or 0):
            t.add_row(r["pipeline"], r["run_id"], f"{r['batch_size']:,}", str(r["num_batches"]),
                      f"{r['avg_batch_size']:,.1f}", f"{r['total_records']:,}",
                      str(r["malformed_records"]), f"{r['runtime_seconds']:.2f}")
        console.print(t)
        console.print("Check result equivalence with:  python3 tools/compare_runs.py --db " + db)
    finally:
        store.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Report stored ETL results from MySQL or PostgreSQL")
    ap.add_argument("--run-id")
    ap.add_argument("--pipeline", choices=PIPELINES, help="latest run of this pipeline")
    ap.add_argument("--scope", choices=["FINAL", "BATCH"], default="FINAL")
    ap.add_argument("--batch", type=int, help="with --scope BATCH: only this batch")
    ap.add_argument("--rows", type=int, default=25, help="rows shown per query (0 = all)")
    ap.add_argument("--no-batches", action="store_true", help="hide the per-batch table")
    ap.add_argument("--list", action="store_true", help="list all runs")
    ap.add_argument("--compare", action="store_true", help="latest run of every pipeline")
    ap.add_argument("--batch-size", type=int, help="with --compare: only runs with this batch size")
    ap.add_argument("--db", choices=["mysql", "postgresql"], help="database to read (default: config target)")
    ap.add_argument("--config")
    args = ap.parse_args()
    cfg = load_config(args.config)
    db = reader_db(cfg, args.db)

    if args.list:
        render_list(cfg, db)
        return 0
    if args.compare:
        render_compare(cfg, args.batch_size, db)
        return 0
    store = open_store(cfg, db)
    run_id = resolve_run_id(store, args.run_id, args.pipeline)
    store.close()
    if not run_id:
        console.print("[yellow]No successful run found. Run  python3 etl.py  first.[/yellow]")
        return 1
    render_run(cfg, run_id, rows=args.rows, scope=args.scope, batch=args.batch,
               show_batches=not args.no_batches, db=db)
    return 0


if __name__ == "__main__":
    sys.exit(main())
