#!/usr/bin/env python3
"""
Exports the experiment results stored in MySQL:
  * results/<batch_size>/<pipeline>_q{1,2,3}_final.csv  (sample outputs)
  * results/runs_summary.csv
  * report/generated/*.tex                              (tables/macros used by report.tex)

Uses the latest successful run of every pipeline for every batch size that has runs.

  python3 tools/export_results.py [--main-batch-size 100000]
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from controller.config import PIPELINE_LABELS, load_config  # noqa: E402
from controller.mysql_store import MySQLStore  # noqa: E402
from controller.reporting import get_query  # noqa: E402

GEN = ROOT / "report" / "generated"
RES = ROOT / "results"
ORDER = ["mapreduce", "pig", "hive", "mongodb"]
DATASETS = {
    "batches": "SELECT batch_id, record_count, malformed_count FROM run_batches WHERE run_id=%s",
    "q1": ("SELECT result_scope, batch_id, log_date, status_code, request_count, total_bytes "
           "FROM q1_daily_traffic WHERE run_id=%s"),
    "q2": ("SELECT result_scope, batch_id, rank_no, resource_path, request_count, total_bytes, "
           "distinct_host_count FROM q2_top_resources WHERE run_id=%s"),
    "q3": ("SELECT result_scope, batch_id, log_date, log_hour, error_request_count, "
           "total_request_count, error_rate, distinct_error_hosts FROM q3_hourly_errors WHERE run_id=%s"),
}


def tex(s) -> str:
    s = str(s)
    for a, b in [("\\", r"\textbackslash{}"), ("&", r"\&"), ("%", r"\%"), ("$", r"\$"), ("#", r"\#"),
                 ("_", r"\_"), ("{", r"\{"), ("}", r"\}"), ("~", r"\textasciitilde{}"),
                 ("^", r"\textasciicircum{}")]:
        s = s.replace(a, b)
    return s


def n(v) -> str:
    return f"{v:,}".replace(",", "{,}")


def fetch_all(store, run_id):
    out = {}
    for k, sql in DATASETS.items():
        rows = [tuple(round(v, 12) if isinstance(v, float) else (v if isinstance(v, int) else str(v))
                      for v in r.values()) for r in store.query(sql, (run_id,))]
        out[k] = sorted(rows)
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--main-batch-size", type=int, default=100000)
    args = ap.parse_args()
    cfg = load_config()
    store = MySQLStore(cfg.mysql).connect()
    GEN.mkdir(parents=True, exist_ok=True)
    RES.mkdir(parents=True, exist_ok=True)

    # Latest successful full-dataset run (development runs with --limit are skipped) per
    # (batch size, pipeline).
    runs = store.query("SELECT * FROM etl_runs WHERE status='SUCCESS' ORDER BY started_at")
    by_bs: dict[int, dict[str, dict]] = {}
    for r in runs:
        if json.loads(r["engine_details"] or "{}").get("limit") is not None:
            continue
        by_bs.setdefault(r["batch_size"], {})[r["pipeline"]] = r

    # ---------------- runs summary CSV
    with open(RES / "runs_summary.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["batch_size", "pipeline", "run_id", "runtime_seconds", "num_batches", "avg_batch_size",
                    "total_records", "valid_records", "malformed_records", "engine_details"])
        for bs, d in sorted(by_bs.items()):
            for p in ORDER:
                if p in d:
                    r = d[p]
                    w.writerow([bs, p, r["run_id"], r["runtime_seconds"], r["num_batches"], r["avg_batch_size"],
                                r["total_records"], r["valid_records"], r["malformed_records"],
                                r["engine_details"]])

    main_runs = by_bs.get(args.main_batch_size, {})
    if not main_runs:
        print(f"no runs with batch size {args.main_batch_size}")
        return 1

    # ---------------- CSV sample outputs (FINAL scope)
    for bs, d in by_bs.items():
        (RES / str(bs)).mkdir(exist_ok=True)
        for p, r in d.items():
            for q in ("q1", "q2", "q3"):
                rows = get_query(store, r["run_id"], q, "FINAL")
                if rows:
                    with open(RES / str(bs) / f"{p}_{q}_final.csv", "w", newline="") as f:
                        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
                        w.writeheader()
                        w.writerows(rows)

    # ---------------- equivalence per batch size
    eq_lines = []
    for bs, d in sorted(by_bs.items()):
        present = [p for p in ORDER if p in d]
        if len(present) < 2:
            continue
        data = {p: fetch_all(store, d[p]["run_id"]) for p in present}
        base = present[0]
        for p in present[1:]:
            cells = []
            for k in DATASETS:
                same = data[base][k] == data[p][k]
                cells.append((r"\textcolor{ok}{identical}" if same else r"\textcolor{bad}{DIFFERENT}")
                             + f" ({n(len(data[p][k]))})")
            eq_lines.append(f"{n(bs)} & {PIPELINE_LABELS[base]} vs {PIPELINE_LABELS[p]} & " + " & ".join(cells)
                            + r" \\")
    (GEN / "equivalence_rows.tex").write_text("\n".join(eq_lines) + "\n")

    # ---------------- runtime table + plot data (all batch sizes)
    rt_lines, plot = [], {}
    for bs, d in sorted(by_bs.items()):
        for p in ORDER:
            if p not in d:
                continue
            r = d[p]
            det = json.loads(r["engine_details"] or "{}")
            stage = sum(v for k, v in det.items() if k.startswith("stage_") and isinstance(v, (int, float)))
            rt_lines.append(
                f"{n(bs)} & {PIPELINE_LABELS[p]} & {r['num_batches']} & {r['avg_batch_size']:,.2f}".replace(",", "{,}")
                + f" & {stage:.1f} & {det.get('engine_s', 0):.1f} & {det.get('fetch_s', 0):.1f}"
                + f" & {det.get('mysql_load_s', 0):.1f} & \\textbf{{{r['runtime_seconds']:.1f}}} \\\\")
            plot.setdefault(p, []).append((bs, r["runtime_seconds"]))
        rt_lines.append(r"\midrule")
    if rt_lines and rt_lines[-1] == r"\midrule":
        rt_lines.pop()
    (GEN / "runtime_rows.tex").write_text("\n".join(rt_lines) + "\n")

    coords = []
    for p in ORDER:
        if p in main_runs:
            coords.append(f"({PIPELINE_LABELS[p].replace('Apache ', '').replace('Hadoop ', '')},"
                          f"{main_runs[p]['runtime_seconds']:.1f})")
    (GEN / "runtime_plot_coords.tex").write_text(" ".join(coords) + "\n")
    bs_plot = []
    for p in ORDER:
        pts = sorted(plot.get(p, []))
        if pts:
            bs_plot.append(r"\addplot+[mark=*] coordinates {" +
                           " ".join(f"({bs/1000:.0f},{t:.1f})" for bs, t in pts) + "};" +
                           r"\addlegendentry{" + PIPELINE_LABELS[p] + "}")
    (GEN / "batch_plot.tex").write_text("\n".join(bs_plot) + "\n")

    # ---------------- query output excerpts from the reference (MapReduce) main run
    ref = main_runs.get("mapreduce") or next(iter(main_runs.values()))
    rid = ref["run_id"]
    q2 = get_query(store, rid, "q2", "FINAL")
    (GEN / "q2_rows.tex").write_text("\n".join(
        f"{r['rank_no']} & \\texttt{{{tex(r['resource_path'])}}} & {n(r['request_count'])} & "
        f"{n(r['total_bytes'])} & {n(r['distinct_host_count'])} \\\\" for r in q2) + "\n")

    q1 = get_query(store, rid, "q1", "FINAL")
    q1_ex = [r for r in q1 if str(r["log_date"]) in ("1995-07-13", "1995-08-01")]
    (GEN / "q1_rows.tex").write_text("\n".join(
        f"{r['log_date']} & {r['status_code']} & {n(r['request_count'])} & {n(r['total_bytes'])} \\\\"
        for r in q1_ex) + "\n")

    q3 = get_query(store, rid, "q3", "FINAL")
    q3_top = sorted(q3, key=lambda r: (-r["error_request_count"], str(r["log_date"]), r["log_hour"]))[:10]
    (GEN / "q3_rows.tex").write_text("\n".join(
        f"{r['log_date']} & {r['log_hour']} & {n(r['error_request_count'])} & {n(r['total_request_count'])} & "
        f"{r['error_rate']:.4f} & {n(r['distinct_error_hosts'])} \\\\" for r in q3_top) + "\n")

    days = sorted({str(r["log_date"]) for r in q1})
    statuses = sorted({r["status_code"] for r in q1})
    tot_err = sum(r["error_request_count"] for r in q3)
    tot_req = sum(r["total_request_count"] for r in q3)
    macros = {
        "TotalRecords": n(ref["total_records"]),
        "ValidRecords": n(ref["valid_records"]),
        "MalformedRecords": n(ref["malformed_records"]),
        "MainBatchSize": n(ref["batch_size"]),
        "MainNumBatches": str(ref["num_batches"]),
        "MainAvgBatch": f"{ref['avg_batch_size']:,.2f}".replace(",", "{,}"),
        "QOneRows": n(len(q1)),
        "QThreeRows": n(len(q3)),
        "NumDays": str(len(days)),
        "NumStatus": str(len(statuses)),
        "StatusList": ", ".join(str(s) for s in statuses),
        "TotalErrors": n(tot_err),
        "OverallErrorRate": f"{tot_err / tot_req * 100:.2f}",
        "RefRun": tex(rid),
        "BatchSizes": ", ".join(n(b) for b in sorted(by_bs)),
    }
    for p in ORDER:
        if p in main_runs:
            key = {"mapreduce": "MR", "pig": "Pig", "hive": "Hive", "mongodb": "Mongo"}[p]
            macros[f"Rt{key}"] = f"{main_runs[p]['runtime_seconds']:.1f}"
    (GEN / "macros.tex").write_text("\n".join(f"\\newcommand{{\\{k}}}{{{v}}}" for k, v in macros.items()) + "\n")
    tables = {
        "EquivalenceRows": GEN / "equivalence_rows.tex",
        "RuntimeRows": GEN / "runtime_rows.tex",
        "QTwoRows": GEN / "q2_rows.tex",
        "QOneExRows": GEN / "q1_rows.tex",
        "QThreeExRows": GEN / "q3_rows.tex",
    }
    # Table bodies are written as macros, because \input inside a tabular breaks the rules.
    NL = chr(10)
    BS = chr(92)
    with open(GEN / "tables.tex", "w") as f:
        for name, path in tables.items():
            f.write(BS + "newcommand{" + BS + name + "}{%" + NL + path.read_text().rstrip() + NL + "}" + NL)
        f.write(BS + "newcommand{" + BS + "RuntimePlot}{" + BS + "addplot[fill=acc!70,draw=acc] coordinates {"
                + (GEN / "runtime_plot_coords.tex").read_text().strip() + "};}" + NL)
    store.close()
    print("exported:", sorted(p.name for p in GEN.iterdir()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
