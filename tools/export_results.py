#!/usr/bin/env python3
"""
Exports the experiment results stored in MySQL and/or PostgreSQL.

Per database (the latest successful full-dataset run of every pipeline and batch size):
  MySQL      -> results/<batch_size>/*.csv, results/runs_summary.csv, report/generated/*.tex
  PostgreSQL -> results/postgresql/<batch_size>/*.csv, results/postgresql/runs_summary.csv,
                report/generated/postgresql/*.tex (LaTeX macros prefixed with "Pg")
Plus, when both databases hold runs, a MySQL-vs-PostgreSQL comparison:
  report/generated/db_compare.tex

  python3 tools/export_results.py                  # both databases (those that are reachable)
  python3 tools/export_results.py --db postgresql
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
from controller.reporting import get_query  # noqa: E402
from controller.stores import open_store  # noqa: E402

GEN_ROOT = ROOT / "report" / "generated"
ORDER = ["mapreduce", "pig", "hive", "mongodb"]
SHORT = {"mapreduce": "MR", "pig": "Pig", "hive": "Hive", "mongodb": "Mongo"}
DATASETS = {
    "batches": "SELECT batch_id, record_count, malformed_count FROM run_batches WHERE run_id=%s",
    "q1": ("SELECT result_scope, batch_id, log_date, status_code, request_count, total_bytes "
           "FROM q1_daily_traffic WHERE run_id=%s"),
    "q2": ("SELECT result_scope, batch_id, rank_no, resource_path, request_count, total_bytes, "
           "distinct_host_count FROM q2_top_resources WHERE run_id=%s"),
    "q3": ("SELECT result_scope, batch_id, log_date, log_hour, error_request_count, "
           "total_request_count, error_rate, distinct_error_hosts FROM q3_hourly_errors WHERE run_id=%s"),
}
NL, BS = "\n", "\\"


def tex(s) -> str:
    s = str(s)
    for a, b in [("\\", r"\textbackslash{}"), ("&", r"\&"), ("%", r"\%"), ("$", r"\$"), ("#", r"\#"),
                 ("_", r"\_"), ("{", r"\{"), ("}", r"\}"), ("~", r"\textasciitilde{}"),
                 ("^", r"\textasciicircum{}")]:
        s = s.replace(a, b)
    return s


def n(v) -> str:
    return f"{v:,}".replace(",", "{,}")


def ident(same: bool, count: int) -> str:
    return (r"\textcolor{ok}{identical}" if same else r"\textcolor{bad}{DIFFERENT}") + f" ({n(count)})"


def fetch_all(store, run_id):
    out = {}
    for k, sql in DATASETS.items():
        out[k] = sorted(tuple(round(v, 12) if isinstance(v, float) else (v if isinstance(v, int) else str(v))
                              for v in r.values()) for r in store.query(sql, (run_id,)))
    return out


def experiment_runs(store) -> dict[int, dict[str, dict]]:
    """Latest successful full-dataset run (runs with --limit are skipped) per (batch size, pipeline)."""
    by_bs: dict[int, dict[str, dict]] = {}
    for r in store.query("SELECT * FROM etl_runs WHERE status='SUCCESS' ORDER BY started_at"):
        if json.loads(r["engine_details"] or "{}").get("limit") is not None:
            continue
        by_bs.setdefault(r["batch_size"], {})[r["pipeline"]] = r
    return by_bs


def details(r) -> dict:
    return json.loads(r["engine_details"] or "{}")


def load_time(r) -> float:
    d = details(r)
    return sum(v for k, v in d.items() if k.endswith("_load_s") and isinstance(v, (int, float)))


def write_macros(path: Path, macros: dict, tables: dict) -> None:
    with open(path, "w") as f:
        for k, v in macros.items():
            f.write(BS + "newcommand{" + BS + k + "}{" + str(v) + "}" + NL)
        for k, body in tables.items():
            f.write(BS + "newcommand{" + BS + k + "}{%" + NL + body.rstrip() + NL + "}" + NL)


def export_db(cfg, db: str, main_bs: int) -> dict | None:
    pre = "" if db == "mysql" else "Pg"
    gen = GEN_ROOT if db == "mysql" else GEN_ROOT / "postgresql"
    res = ROOT / "results" if db == "mysql" else ROOT / "results" / "postgresql"
    try:
        store = open_store(cfg, db)
    except SystemExit as e:
        print(f"skipping {db}: {e}")
        return None
    try:
        by_bs = experiment_runs(store)
        main_runs = by_bs.get(main_bs, {})
        if not main_runs:
            print(f"{db}: no runs with batch size {main_bs}")
            return None
        gen.mkdir(parents=True, exist_ok=True)
        res.mkdir(parents=True, exist_ok=True)

        # runs summary + FINAL CSVs
        with open(res / "runs_summary.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["database", "batch_size", "pipeline", "run_id", "runtime_seconds", "num_batches",
                        "avg_batch_size", "total_records", "valid_records", "malformed_records", "engine_details"])
            for bs, d in sorted(by_bs.items()):
                for p in ORDER:
                    if p in d:
                        r = d[p]
                        w.writerow([db, bs, p, r["run_id"], r["runtime_seconds"], r["num_batches"],
                                    r["avg_batch_size"], r["total_records"], r["valid_records"],
                                    r["malformed_records"], r["engine_details"]])
        for bs, d in by_bs.items():
            (res / str(bs)).mkdir(exist_ok=True)
            for p, r in d.items():
                for q in ("q1", "q2", "q3"):
                    rows = get_query(store, r["run_id"], q, "FINAL")
                    if rows:
                        with open(res / str(bs) / f"{p}_{q}_final.csv", "w", newline="") as f:
                            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
                            w.writeheader()
                            w.writerows(rows)

        # equivalence across pipelines
        eq = []
        for bs, d in sorted(by_bs.items()):
            present = [p for p in ORDER if p in d]
            if len(present) < 2:
                continue
            data = {p: fetch_all(store, d[p]["run_id"]) for p in present}
            base = present[0]
            for p in present[1:]:
                cells = [ident(data[base][k] == data[p][k], len(data[p][k])) for k in DATASETS]
                eq.append(f"{n(bs)} & {PIPELINE_LABELS[base]} vs {PIPELINE_LABELS[p]} & "
                          + " & ".join(cells) + r" \\")

        # runtime table + plots
        rt, plot = [], {}
        for bs, d in sorted(by_bs.items()):
            for p in ORDER:
                if p not in d:
                    continue
                r, det = d[p], details(d[p])
                stage = sum(v for k, v in det.items() if k.startswith("stage_") and isinstance(v, (int, float)))
                rt.append(f"{n(bs)} & {PIPELINE_LABELS[p]} & {r['num_batches']} & "
                          + f"{r['avg_batch_size']:,.2f}".replace(",", "{,}")
                          + f" & {stage:.1f} & {det.get('engine_s', 0):.1f} & {det.get('fetch_s', 0):.1f}"
                          + f" & {load_time(r):.2f} & \\textbf{{{r['runtime_seconds']:.1f}}} \\\\")
                plot.setdefault(p, []).append((bs, r["runtime_seconds"]))
            rt.append(r"\midrule")
        if rt and rt[-1] == r"\midrule":
            rt.pop()
        coords = " ".join(f"({PIPELINE_LABELS[p].replace('Apache ', '').replace('Hadoop ', '')},"
                          f"{main_runs[p]['runtime_seconds']:.1f})" for p in ORDER if p in main_runs)
        batch_plot = NL.join(
            r"\addplot+[mark=*] coordinates {" + " ".join(f"({bs / 1000:.0f},{t:.1f})" for bs, t in sorted(plot[p]))
            + "};" + r"\addlegendentry{" + PIPELINE_LABELS[p] + "}" for p in ORDER if p in plot)
        (gen / "batch_plot.tex").write_text(batch_plot + NL)

        tables = {
            pre + "EquivalenceRows": NL.join(eq),
            pre + "RuntimeRows": NL.join(rt),
            pre + "RuntimePlot": r"\addplot[fill=acc!70,draw=acc] coordinates {" + coords + "};",
        }

        # query excerpts (reference run: MapReduce)
        ref = main_runs.get("mapreduce") or next(iter(main_runs.values()))
        rid = ref["run_id"]
        q1 = get_query(store, rid, "q1", "FINAL")
        q2 = get_query(store, rid, "q2", "FINAL")
        q3 = get_query(store, rid, "q3", "FINAL")
        tables[pre + "QTwoRows"] = NL.join(
            f"{r['rank_no']} & \\texttt{{{tex(r['resource_path'])}}} & {n(r['request_count'])} & "
            f"{n(r['total_bytes'])} & {n(r['distinct_host_count'])} \\\\" for r in q2)
        tables[pre + "QOneExRows"] = NL.join(
            f"{r['log_date']} & {r['status_code']} & {n(r['request_count'])} & {n(r['total_bytes'])} \\\\"
            for r in q1 if str(r["log_date"]) in ("1995-07-13", "1995-08-01"))
        q3_top = sorted(q3, key=lambda r: (-r["error_request_count"], str(r["log_date"]), r["log_hour"]))[:10]
        tables[pre + "QThreeExRows"] = NL.join(
            f"{r['log_date']} & {r['log_hour']} & {n(r['error_request_count'])} & {n(r['total_request_count'])} & "
            f"{r['error_rate']:.4f} & {n(r['distinct_error_hosts'])} \\\\" for r in q3_top)

        tot_err = sum(r["error_request_count"] for r in q3)
        tot_req = sum(r["total_request_count"] for r in q3)
        statuses = sorted({r["status_code"] for r in q1})
        macros = {
            pre + "TotalRecords": n(ref["total_records"]),
            pre + "ValidRecords": n(ref["valid_records"]),
            pre + "MalformedRecords": n(ref["malformed_records"]),
            pre + "MainBatchSize": n(ref["batch_size"]),
            pre + "MainNumBatches": str(ref["num_batches"]),
            pre + "MainAvgBatch": f"{ref['avg_batch_size']:,.2f}".replace(",", "{,}"),
            pre + "QOneRows": n(len(q1)),
            pre + "QThreeRows": n(len(q3)),
            pre + "NumDays": str(len({str(r['log_date']) for r in q1})),
            pre + "NumStatus": str(len(statuses)),
            pre + "StatusList": ", ".join(str(s) for s in statuses),
            pre + "TotalErrors": n(tot_err),
            pre + "OverallErrorRate": f"{tot_err / tot_req * 100:.2f}",
            pre + "RefRun": tex(rid),
            pre + "BatchSizes": ", ".join(n(b) for b in sorted(by_bs)),
            pre + "NumRuns": str(sum(len(d) for d in by_bs.values())),
        }
        for p in ORDER:
            if p in main_runs:
                macros[pre + "Rt" + SHORT[p]] = f"{main_runs[p]['runtime_seconds']:.1f}"
        write_macros(gen / "macros.tex", macros, {})
        write_macros(gen / "tables.tex", {}, tables)
        export_figures({"store": store, "by_bs": by_bs}, pre, gen, main_bs)
        print(f"{db}: exported {sum(len(d) for d in by_bs.values())} runs -> {gen.relative_to(ROOT)}, "
              f"{res.relative_to(ROOT)}")
        return {"store": store, "by_bs": by_bs}
    except Exception:
        store.close()
        raise


def short_name(p: str) -> str:
    return PIPELINE_LABELS[p].replace("Apache ", "").replace("Hadoop ", "")


def stage_breakdown_plot(by_bs: dict, main_bs: int) -> str:
    """Stacked bars: staging / engine / fetch / load seconds per pipeline (main batch size)."""
    d = by_bs.get(main_bs, {})
    parts = {"Staging input": [], "Engine": [], "Fetch output": [], "Load DB": []}
    for p in ORDER:
        if p not in d:
            continue
        det, name = details(d[p]), short_name(p)
        stage = sum(v for k, v in det.items() if k.startswith("stage_") and isinstance(v, (int, float)))
        parts["Staging input"].append(f"({name},{stage:.2f})")
        parts["Engine"].append(f"({name},{det.get('engine_s', 0):.2f})")
        parts["Fetch output"].append(f"({name},{det.get('fetch_s', 0):.2f})")
        parts["Load DB"].append(f"({name},{load_time(d[p]):.2f})")
    out = [r"\addplot coordinates {" + " ".join(v) + "};" for v in parts.values()]
    return NL.join(out) + NL + r"\legend{" + ",".join(parts) + "}"


def export_figures(info: dict, prefix: str, gen: Path, main_bs: int) -> dict:
    """Figure data for the query-result graphs and the runtime breakdown."""
    from datetime import date
    store, by_bs = info["store"], info["by_bs"]
    main = by_bs[main_bs]
    ref = main.get("mapreduce") or next(iter(main.values()))
    q1 = get_query(store, ref["run_id"], "q1", "FINAL")
    q2 = get_query(store, ref["run_id"], "q2", "FINAL")
    q3 = get_query(store, ref["run_id"], "q3", "FINAL")
    start = date(1995, 7, 1)

    def dayx(d) -> int:
        d = d if isinstance(d, date) else date.fromisoformat(str(d))
        return (d - start).days + 1

    req_day, err_day = {}, {}
    for r in q1:
        req_day[dayx(r["log_date"])] = req_day.get(dayx(r["log_date"]), 0) + r["request_count"]
    for r in q3:
        err_day[dayx(r["log_date"])] = err_day.get(dayx(r["log_date"]), 0) + r["error_request_count"]
    err_hour, req_hour = [0] * 24, [0] * 24
    for r in q3:
        err_hour[r["log_hour"]] += r["error_request_count"]
        req_hour[r["log_hour"]] += r["total_request_count"]
    top = q2[:10]
    labels = ",".join(r"{\texttt{" + tex(r["resource_path"]) + "}}" for r in reversed(top))
    figs = {
        # days without any log record (server outage) are emitted as nan -> gap in the line
        prefix + "FigDailyRequests": " ".join(f"({x},{req_day[x] / 1000:.2f})" if x in req_day else f"({x},nan)"
                                              for x in range(1, 63)),
        prefix + "FigDailyErrors": " ".join(f"({x},{err_day[x]})" if x in err_day else f"({x},nan)"
                                            for x in range(1, 63)),
        prefix + "MissingDays": ", ".join(str(start.fromordinal(start.toordinal() + x - 1).strftime("%-d %b"))
                                          for x in range(1, 63) if x not in req_day),
        prefix + "FigHourErrors": " ".join(f"({h},{err_hour[h]})" for h in range(24)),
        prefix + "FigHourRate": " ".join(f"({h},{(err_hour[h] / req_hour[h] * 100) if req_hour[h] else 0:.3f})"
                                         for h in range(24)),
        # complete axis (pgfplots does not expand a macro inside yticklabels)
        prefix + "FigTopTenAxis": (
            r"\begin{axis}[xbar, width=0.55\linewidth, height=6.2cm, bar width=7pt, xmin=0,"
            r" xlabel={requests (thousands)}, ytick={0,...,9}, yticklabels={" + labels + "},"
            r" yticklabel style={font=\scriptsize}, nodes near coords,"
            r" nodes near coords style={font=\scriptsize}, enlarge y limits=0.07,"
            r" enlarge x limits={upper,value=0.15}, title={\small Q2: top 10 requested resources}]" + NL
            + r"\addplot[fill=acc!70,draw=acc] coordinates {"
            + " ".join(f"({r['request_count'] / 1000:.1f},{i})" for i, r in enumerate(reversed(top)))
            + "};" + NL + r"\end{axis}"),
        prefix + "FigStageBreakdown": stage_breakdown_plot(by_bs, main_bs),
    }
    write_macros(gen / "figures.tex", {}, figs)
    return figs


def export_db_compare(my: dict, pg: dict) -> None:
    """MySQL vs PostgreSQL: runtime, load time and result identity per pipeline and batch size."""
    rows, bars_my, bars_pg, load_my, load_pg = [], [], [], [], []
    for bs in sorted(set(my["by_bs"]) & set(pg["by_bs"])):
        for p in ORDER:
            a, b = my["by_bs"][bs].get(p), pg["by_bs"][bs].get(p)
            if not (a and b):
                continue
            da, db_ = fetch_all(my["store"], a["run_id"]), fetch_all(pg["store"], b["run_id"])
            same = all(da[k] == db_[k] for k in DATASETS)
            rows.append(f"{n(bs)} & {PIPELINE_LABELS[p]} & {a['runtime_seconds']:.1f} & {b['runtime_seconds']:.1f} & "
                        f"{load_time(a):.2f} & {load_time(b):.2f} & "
                        + (r"\textcolor{ok}{identical}" if same else r"\textcolor{bad}{DIFFERENT}") + r" \\")
            if bs == 100000:
                name = PIPELINE_LABELS[p].replace("Apache ", "").replace("Hadoop ", "")
                bars_my.append(f"({name},{a['runtime_seconds']:.1f})")
                bars_pg.append(f"({name},{b['runtime_seconds']:.1f})")
                load_my.append(f"({name},{load_time(a) * 1000:.0f})")
                load_pg.append(f"({name},{load_time(b) * 1000:.0f})")
        rows.append(r"\midrule")
    if rows and rows[-1] == r"\midrule":
        rows.pop()
    tables = {
        "DbCompareRows": NL.join(rows),
        "DbComparePlot": (r"\addplot[fill=acc!70,draw=acc] coordinates {" + " ".join(bars_my) + "};"
                          + r"\addplot[fill=orange!60,draw=orange!80!black] coordinates {" + " ".join(bars_pg) + "};"
                          + r"\legend{MySQL,PostgreSQL}"),
        "DbLoadPlot": (r"\addplot[fill=acc!70,draw=acc] coordinates {" + " ".join(load_my) + "};"
                       + r"\addplot[fill=orange!60,draw=orange!80!black] coordinates {" + " ".join(load_pg) + "};"
                       + r"\legend{MySQL,PostgreSQL}"),
    }
    write_macros(GEN_ROOT / "db_compare.tex", {}, tables)
    print("db comparison exported -> report/generated/db_compare.tex")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", choices=["mysql", "postgresql", "both"], default="both")
    ap.add_argument("--main-batch-size", type=int, default=100000)
    args = ap.parse_args()
    cfg = load_config()
    dbs = ["mysql", "postgresql"] if args.db == "both" else [args.db]
    out = {db: export_db(cfg, db, args.main_batch_size) for db in dbs}
    if out.get("mysql") and out.get("postgresql"):
        export_db_compare(out["mysql"], out["postgresql"])
    for o in out.values():
        if o:
            o["store"].close()
    return 0 if any(out.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
