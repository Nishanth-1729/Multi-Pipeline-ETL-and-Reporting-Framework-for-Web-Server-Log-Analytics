#!/usr/bin/env python3
"""
Multi-pipeline ETL tool for the NASA HTTP web-server logs.

Examples
  python3 etl.py                                  # interactive menu
  python3 etl.py --pipeline pig --batch-size 100000
  python3 etl.py --pipeline hive --verbose        # stream the engine's own output
  python3 etl.py --pipeline pig --db postgresql   # load into PostgreSQL (mysql | postgresql | both)
  python3 etl.py --init-db --db both              # create the schema(s) only
"""
from __future__ import annotations

import argparse
import sys

from rich.console import Console
from rich.panel import Panel
from rich.prompt import IntPrompt, Prompt
from rich.table import Table

from controller.config import PIPELINE_LABELS, PIPELINES, load_config
from controller.engines import EngineError
from controller.runner import run_pipeline
from controller.stores import DB_LABELS, open_store, reader_db, targets_for

console = Console()


def choose_db_interactively(default_db: str) -> str:
    return Prompt.ask("Result database", choices=["mysql", "postgresql", "both"], default=default_db)


def choose_interactively(default_batch: int) -> tuple[str, int]:
    t = Table(title="Select the execution pipeline", show_header=True, header_style="bold cyan")
    t.add_column("#", justify="right")
    t.add_column("Pipeline")
    t.add_column("Technology")
    for i, p in enumerate(PIPELINES, start=1):
        t.add_row(str(i), p, PIPELINE_LABELS[p])
    console.print(t)
    choice = Prompt.ask("Pipeline", choices=[str(i) for i in range(1, len(PIPELINES) + 1)] + PIPELINES,
                        default="1")
    pipeline = PIPELINES[int(choice) - 1] if choice.isdigit() else choice
    batch = IntPrompt.ask("Batch size (input log records per batch)", default=default_batch)
    return pipeline, batch


def main() -> int:
    ap = argparse.ArgumentParser(description="NASA log multi-pipeline ETL (Pig | MapReduce | MongoDB | Hive)")
    ap.add_argument("--pipeline", "-p", choices=PIPELINES, help="execution pipeline (menu if omitted)")
    ap.add_argument("--batch-size", "-b", type=int, help="input log records per batch")
    ap.add_argument("--config", help="path to config.ini (default config/config.ini)")
    ap.add_argument("--verbose", "-v", action="store_true", help="stream engine output to the console")
    ap.add_argument("--keep-work", action="store_true", help="keep local staging files under work/")
    ap.add_argument("--limit", type=int, help="DEVELOPMENT ONLY: process just the first N records")
    ap.add_argument("--db", choices=["mysql", "postgresql", "both"],
                    help="result database(s); default: [database] target in config.ini")
    ap.add_argument("--init-db", action="store_true", help="create the database schema(s) and exit")
    ap.add_argument("--no-report", action="store_true", help="do not print the report after the run")
    args = ap.parse_args()

    cfg = load_config(args.config)

    if args.init_db:
        for target in targets_for(cfg, args.db):
            store = open_store(cfg, target)
            store.ensure_schema()
            store.close()
            console.print(f"[green]{DB_LABELS[target]} schema ready in database '{store.db}'.[/green]")
        return 0

    console.print(Panel.fit("[bold]NASA HTTP Log Analytics - Multi-Pipeline ETL[/bold]\n"
                            "Pig | MapReduce | MongoDB | Hive  ->  MySQL | PostgreSQL", border_style="cyan"))
    db = args.db
    if args.pipeline:
        pipeline = args.pipeline
        batch_size = args.batch_size or cfg.default_batch_size
    else:
        pipeline, batch_size = choose_interactively(args.batch_size or cfg.default_batch_size)
        if not db:
            db = choose_db_interactively(cfg.db_target)

    def log(msg: str) -> None:
        console.print(f"[dim]{msg}[/dim]" if msg.startswith("$") else msg)

    try:
        with console.status(f"[bold cyan]{PIPELINE_LABELS[pipeline]} pipeline running ...",
                            spinner="dots") if not args.verbose else _null():
            meta = run_pipeline(cfg, pipeline, batch_size, limit=args.limit, verbose=args.verbose,
                                keep_work=args.keep_work, log=log, db=db)
    except EngineError as e:
        console.print(f"[bold red]Run failed:[/bold red] {e}")
        return 1

    console.print(Panel.fit(
        f"[bold green]Run {meta['run_id']} completed[/bold green]\n"
        f"pipeline        : {PIPELINE_LABELS[pipeline]}\n"
        f"result database : {' + '.join(meta['loaded_into'])}\n"
        f"runtime         : {meta['runtime_seconds']:.2f} s (input read -> database commit)\n"
        f"batches         : {meta['num_batches']} (IDs 1..{meta['num_batches']}), batch size {batch_size:,}\n"
        f"avg batch size  : {meta['avg_batch_size']:,.2f}\n"
        f"records         : {meta['total_records']:,} total, {meta['valid_records']:,} valid, "
        f"{meta['malformed_records']:,} malformed\n"
        f"step timings (s): {meta['timings']}",
        border_style="green"))

    shown_db = reader_db(cfg, db)
    if not args.no_report:
        from report import render_run
        render_run(cfg, meta["run_id"], rows=20, db=shown_db)
    else:
        console.print(f"View the report with:  python3 report.py --db {shown_db} --run-id {meta['run_id']}")
    return 0


class _null:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


if __name__ == "__main__":
    sys.exit(main())
