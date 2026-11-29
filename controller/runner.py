"""
Run orchestration: one complete ETL run with the selected pipeline.

Runtime = from opening the first input file until the MySQL transaction holding the
results has committed (engine build, connectivity checks and report rendering excluded).
"""
from __future__ import annotations

import shutil
import time
import traceback
from datetime import datetime

from .config import PIPELINE_LABELS, Config
from .engines import ENGINES, EngineError
from .stores import open_store, targets_for


def rank_q2(rows: list[list]) -> list[list]:
    """Assigns rank 1..20 inside each (scope, batch) group: request_count DESC, resource_path ASC."""
    groups: dict[tuple, list] = {}
    for s, b, p, c, by, h in rows:
        groups.setdefault((s, b), []).append((p, c, by, h))
    ranked = []
    for (s, b), items in groups.items():
        items.sort(key=lambda t: (-t[1], t[0]))
        if len(items) > 20:
            raise EngineError(f"Q2 returned {len(items)} rows for {s}/{b}; expected at most 20")
        for i, (p, c, by, h) in enumerate(items, start=1):
            ranked.append([s, b, i, p, c, by, h])
    return ranked


def validate(infos, results) -> list[str]:
    """Cross-checks the engine's batch statistics against the controller's own counts."""
    problems = []
    engine_stats = {b: (t, m) for b, t, m in results["stats"]}
    for info in infos:
        t = engine_stats.get(info.batch_id, (0, 0))[0]
        if t != info.record_count:
            problems.append(f"batch {info.batch_id}: controller staged {info.record_count} records, "
                            f"engine counted {t}")
    extra = set(engine_stats) - {i.batch_id for i in infos}
    if extra:
        problems.append(f"engine reported unknown batches: {sorted(extra)}")
    return problems


def run_pipeline(cfg: Config, pipeline: str, batch_size: int, *, limit: int | None = None,
                 verbose: bool = False, keep_work: bool = False, log=print,
                 db: str | None = None) -> dict:
    if pipeline not in ENGINES:
        raise SystemExit(f"unknown pipeline {pipeline!r}; choose one of {', '.join(ENGINES)}")
    if batch_size < 1000:
        raise SystemExit("batch size must be at least 1000 records")
    missing = [str(f) for f in cfg.input_files if not f.exists()]
    if missing:
        raise SystemExit("input file(s) not found: " + ", ".join(missing))

    started_at = datetime.now()
    run_id = f"{pipeline}_{started_at:%Y%m%d_%H%M%S}"
    work = cfg.work_dir / run_id
    work.mkdir(parents=True, exist_ok=True)

    log(f"Run {run_id}: pipeline = {PIPELINE_LABELS[pipeline]}, batch size = {batch_size:,}"
        + (f", LIMIT = {limit:,} records (development run)" if limit else ""))

    # --- setup that is not part of the measured runtime -----------------------------------
    stores = []
    for target in targets_for(cfg, db):
        s = open_store(cfg, target)
        s.ensure_schema()
        stores.append(s)
    log("Result database(s): " + " + ".join(f"{s.label} '{s.db}'" for s in stores))
    engine = ENGINES[pipeline](cfg, run_id, work, log, verbose)
    engine.prepare()

    meta = {"run_id": run_id, "pipeline": pipeline, "batch_size": batch_size,
            "started_at": started_at,
            "input_files": ", ".join(f.name for f in cfg.input_files)}
    t0 = time.perf_counter()                       # <-- runtime starts: reading the input
    try:
        infos, results = engine.execute(cfg.input_files, batch_size, limit)
        problems = validate(infos, results)
        if problems:
            raise EngineError("batch consistency check failed:\n  " + "\n  ".join(problems))

        total = sum(i.record_count for i in infos)
        malformed = sum(m for _, _, m in results["stats"])
        num_batches = len(infos)
        stats_by_batch = {b: m for b, _, m in results["stats"]}
        batches = [(i.batch_id, i.record_count, stats_by_batch.get(i.batch_id, 0)) for i in infos]
        results["q2_ranked"] = rank_q2(results["q2"])

        meta.update(status="SUCCESS", num_batches=num_batches,
                    avg_batch_size=total / num_batches if num_batches else 0.0,
                    total_records=total, valid_records=total - malformed,
                    malformed_records=malformed)
        meta["engine_details"] = dict(engine.timings, limit=limit, loaded_into=[s.name for s in stores])
        for s in stores:                            # one transaction per database
            log(f"Loading results into {s.label} database '{s.db}' ...")
            t_load = time.perf_counter()
            s.save_run(meta, batches, results)      # commits
            engine.timings[f"{s.name}_load_s"] = round(time.perf_counter() - t_load, 3)
        runtime = time.perf_counter() - t0          # <-- runtime ends: last database committed
        details = dict(engine.timings, limit=limit, loaded_into=[s.name for s in stores])
        finished = datetime.now()
        for s in stores:
            s.finish_run(run_id, round(runtime, 3), finished, details=details)
        meta["runtime_seconds"] = round(runtime, 3)
        meta["timings"] = engine.timings
        meta["loaded_into"] = [s.label for s in stores]
        meta["counts"] = {k: len(results[k]) for k in ("q1", "q2", "q3")}
        return meta
    except BaseException as e:
        meta["runtime_seconds"] = round(time.perf_counter() - t0, 3)
        meta["error"] = f"{e}\n{traceback.format_exc()}"
        for s in stores:
            s.save_failed_run(meta)
        raise
    finally:
        engine.cleanup()
        for s in stores:
            s.close()
        if not keep_work:
            shutil.rmtree(work, ignore_errors=True)
