#!/usr/bin/env python3
"""
Equivalence check across pipelines.

Takes the latest successful run of each pipeline (optionally with a given batch size, or
an explicit list of run IDs) and compares, row by row, everything stored in MySQL:
batch statistics, and the FINAL and BATCH results of Q1, Q2 and Q3.

  python3 tools/compare_runs.py                     # latest run of every pipeline
  python3 tools/compare_runs.py --batch-size 100000
  python3 tools/compare_runs.py --runs pig_... hive_...

Exit code 0 if all compared runs are identical, 1 otherwise.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from rich.console import Console  # noqa: E402
from rich.table import Table  # noqa: E402

from controller.config import load_config  # noqa: E402
from controller.mysql_store import MySQLStore  # noqa: E402
from controller.reporting import latest_per_pipeline  # noqa: E402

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


def fetch(store: MySQLStore, run_id: str) -> dict[str, list[tuple]]:
    out = {}
    for name, sql in DATASETS.items():
        rows = []
        for r in store.query(sql, (run_id,)):
            rows.append(tuple(round(v, 12) if isinstance(v, float) else
                              (str(v) if not isinstance(v, (int, float)) else v) for v in r.values()))
        out[name] = sorted(rows)
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--runs", nargs="+", help="explicit run IDs to compare")
    ap.add_argument("--batch-size", type=int)
    ap.add_argument("--config")
    args = ap.parse_args()
    cfg = load_config(args.config)
    store = MySQLStore(cfg.mysql).connect()
    try:
        if args.runs:
            runs = [store.query("SELECT * FROM etl_runs WHERE run_id=%s", (r,))[0] for r in args.runs]
        else:
            runs = latest_per_pipeline(store, args.batch_size)
        if len(runs) < 2:
            console.print("[yellow]Need at least two successful runs to compare.[/yellow]")
            return 1
        sizes = {r["batch_size"] for r in runs}
        if len(sizes) > 1:
            console.print(f"[yellow]Warning: runs use different batch sizes {sorted(sizes)}; "
                          f"BATCH-scope results and batch tables will differ by design.[/yellow]")
        data = {r["run_id"]: fetch(store, r["run_id"]) for r in runs}
        base = runs[0]
        t = Table(title=f"Equivalence check against {base['pipeline']} ({base['run_id']})",
                  header_style="bold cyan")
        t.add_column("pipeline")
        t.add_column("run_id")
        for name in DATASETS:
            t.add_column(name)
        all_ok = True
        detail = []
        for r in runs[1:]:
            cells = []
            for name in DATASETS:
                a, b = data[base["run_id"]][name], data[r["run_id"]][name]
                same = a == b
                all_ok &= same
                cells.append(f"[green]identical ({len(a)})[/green]" if same
                             else f"[red]DIFFERENT ({len(a)} vs {len(b)})[/red]")
                if not same:
                    sa, sb = set(a), set(b)
                    detail.append((r["pipeline"], name, list(sa - sb)[:3], list(sb - sa)[:3]))
            t.add_row(r["pipeline"], r["run_id"], *cells)
        console.print(t)
        for p, name, only_a, only_b in detail:
            console.print(f"[red]{p} / {name}[/red]\n  only in {base['pipeline']}: {only_a}\n"
                          f"  only in {p}: {only_b}")
        console.print("[bold green]All pipelines produced identical results.[/bold green]" if all_ok
                      else "[bold red]Differences found.[/bold red]")
        return 0 if all_ok else 1
    finally:
        store.close()


if __name__ == "__main__":
    sys.exit(main())
