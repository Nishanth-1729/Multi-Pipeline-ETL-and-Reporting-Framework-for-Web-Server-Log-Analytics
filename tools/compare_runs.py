#!/usr/bin/env python3
"""
Equivalence check of stored results, row by row (batch table and the FINAL and BATCH rows
of Q1, Q2 and Q3).

Across pipelines (one database):
  python3 tools/compare_runs.py                         # latest run of every pipeline
  python3 tools/compare_runs.py --db postgresql --batch-size 100000
  python3 tools/compare_runs.py --runs pig_... hive_...

Across databases (same pipeline and batch size, MySQL vs PostgreSQL):
  python3 tools/compare_runs.py --across-db [--batch-size 100000]

Exit code 0 if everything compared is identical, 1 otherwise.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from rich.console import Console  # noqa: E402
from rich.table import Table  # noqa: E402

from controller.config import load_config  # noqa: E402
from controller.reporting import latest_per_pipeline  # noqa: E402
from controller.stores import open_store, reader_db  # noqa: E402

console = Console()

DATASETS = {
    "batches": "SELECT batch_id, record_count, malformed_count FROM run_batches WHERE run_id=%s",
    "q1": ("SELECT result_scope, batch_id, log_date, status_code, request_count, total_bytes "
           "FROM q1_daily_traffic WHERE run_id=%s"),
    "q2": ("SELECT result_scope, batch_id, rank_no, resource_path, request_count, total_bytes, "
           "distinct_host_count FROM q2_top_resources WHERE run_id=%s"),
    "q3": ("SELECT result_scope, batch_id, log_date, log_hour, error_request_count, "
           "total_request_count, error_rate, distinct_error_hosts FROM q3_hourly_errors WHERE run_id=%s"),
}


def _norm(v):
    if isinstance(v, float):
        return round(v, 12)
    if isinstance(v, int):
        return v
    return str(v)


def fetch(store, run_id: str) -> dict[str, list[tuple]]:
    return {name: sorted(tuple(_norm(v) for v in r.values()) for r in store.query(sql, (run_id,)))
            for name, sql in DATASETS.items()}


def _cells(a: dict, b: dict, detail: list, label: str) -> tuple[list[str], bool]:
    cells, ok = [], True
    for name in DATASETS:
        same = a[name] == b[name]
        ok &= same
        cells.append(f"[green]identical ({len(b[name])})[/green]" if same
                     else f"[red]DIFFERENT ({len(a[name])} vs {len(b[name])})[/red]")
        if not same:
            sa, sb = set(a[name]), set(b[name])
            detail.append((label, name, list(sa - sb)[:3], list(sb - sa)[:3]))
    return cells, ok


def across_pipelines(cfg, db: str, runs_arg, batch_size) -> bool:
    store = open_store(cfg, db)
    try:
        if runs_arg:
            runs = [store.query("SELECT * FROM etl_runs WHERE run_id=%s", (r,))[0] for r in runs_arg]
        else:
            runs = latest_per_pipeline(store, batch_size)
        if len(runs) < 2:
            console.print(f"[yellow]Need at least two successful runs in {store.label} to compare.[/yellow]")
            return False
        sizes = {r["batch_size"] for r in runs}
        if len(sizes) > 1:
            console.print(f"[yellow]Warning: runs use different batch sizes {sorted(sizes)}; "
                          f"BATCH-scope results and batch tables will differ by design.[/yellow]")
        data = {r["run_id"]: fetch(store, r["run_id"]) for r in runs}
        base = runs[0]
        t = Table(title=f"{store.label}: equivalence check against {base['pipeline']} ({base['run_id']})",
                  header_style="bold cyan")
        for c in ["pipeline", "run_id", *DATASETS]:
            t.add_column(c)
        all_ok, detail = True, []
        for r in runs[1:]:
            cells, ok = _cells(data[base["run_id"]], data[r["run_id"]], detail, r["pipeline"])
            all_ok &= ok
            t.add_row(r["pipeline"], r["run_id"], *cells)
        console.print(t)
        _print_detail(detail)
        console.print(f"[bold green]All pipelines produced identical results ({store.label}).[/bold green]"
                      if all_ok else "[bold red]Differences found.[/bold red]")
        return all_ok
    finally:
        store.close()


def across_databases(cfg, batch_size) -> bool:
    my, pg = open_store(cfg, "mysql"), open_store(cfg, "postgresql")
    try:
        my_runs = {r["pipeline"]: r for r in latest_per_pipeline(my, batch_size)}
        pg_runs = {r["pipeline"]: r for r in latest_per_pipeline(pg, batch_size)}
        common = sorted(set(my_runs) & set(pg_runs))
        if not common:
            console.print("[yellow]No pipeline has successful runs in both databases"
                          + (f" with batch size {batch_size}" if batch_size else "") + ".[/yellow]")
            return False
        t = Table(title="MySQL vs PostgreSQL: same pipeline"
                        + (f", batch size {batch_size:,}" if batch_size else ""), header_style="bold cyan")
        for c in ["pipeline", "MySQL run", "PostgreSQL run", *DATASETS]:
            t.add_column(c)
        all_ok, detail = True, []
        for p in common:
            a, b = my_runs[p], pg_runs[p]
            if a["batch_size"] != b["batch_size"]:
                console.print(f"[yellow]{p}: batch sizes differ ({a['batch_size']} vs {b['batch_size']}); "
                              f"use --batch-size.[/yellow]")
            cells, ok = _cells(fetch(my, a["run_id"]), fetch(pg, b["run_id"]), detail, p)
            all_ok &= ok
            t.add_row(p, a["run_id"], b["run_id"], *cells)
        console.print(t)
        _print_detail(detail)
        console.print("[bold green]MySQL and PostgreSQL hold identical results.[/bold green]" if all_ok
                      else "[bold red]Differences found between the databases.[/bold red]")
        return all_ok
    finally:
        my.close()
        pg.close()


def _print_detail(detail) -> None:
    for label, name, only_a, only_b in detail:
        console.print(f"[red]{label} / {name}[/red]\n  only in reference: {only_a}\n  only in {label}: {only_b}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--runs", nargs="+", help="explicit run IDs to compare (one database)")
    ap.add_argument("--batch-size", type=int)
    ap.add_argument("--db", choices=["mysql", "postgresql"], help="database to read (default: config target)")
    ap.add_argument("--across-db", action="store_true", help="compare MySQL against PostgreSQL")
    ap.add_argument("--config")
    args = ap.parse_args()
    cfg = load_config(args.config)
    if args.across_db:
        return 0 if across_databases(cfg, args.batch_size) else 1
    return 0 if across_pipelines(cfg, reader_db(cfg, args.db), args.runs, args.batch_size) else 1


if __name__ == "__main__":
    sys.exit(main())
