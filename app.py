"""
Streamlit front end of the multi-pipeline ETL tool.

    streamlit run app.py

Tabs: run a pipeline, view the report of any stored run, compare pipelines.
The run itself is executed by etl.py (same code path as the CLI).
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

from controller.config import PIPELINE_LABELS, PIPELINES, load_config
from controller.stores import DB_LABELS, BaseStore, open_store, reader_db
from controller.reporting import (QUERY_NAMES, get_batches, get_query, get_run, latest_per_pipeline,
                                  list_runs)

ROOT = Path(__file__).resolve().parent
st.set_page_config(page_title="NASA Log Multi-Pipeline ETL", layout="wide")
cfg = load_config()


read_db = st.sidebar.radio("Read results from", ["mysql", "postgresql"],
                           index=["mysql", "postgresql"].index(reader_db(cfg, None)),
                           format_func=DB_LABELS.get)
st.sidebar.caption("Report and Compare tabs read this database.")


def store() -> BaseStore:
    return open_store(cfg, read_db)


def df(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(rows)


st.title("NASA HTTP Log Analytics: Multi-Pipeline ETL")
st.caption("Same dataset, same ETL rules, same queries. Choose the execution engine: "
           "Pig | MapReduce | MongoDB | Hive. Results are loaded into MySQL and/or PostgreSQL.")

tab_run, tab_report, tab_compare = st.tabs(["Run pipeline", "Report", "Compare pipelines"])

# ----------------------------------------------------------------------------- run
with tab_run:
    c1, c2 = st.columns(2)
    pipeline = c1.radio("Execution pipeline (exactly one)", PIPELINES,
                        format_func=lambda p: f"{PIPELINE_LABELS[p]} ({p})", horizontal=True)
    batch_size = c2.number_input("Batch size (input log records per batch)", min_value=1000,
                                 value=cfg.default_batch_size, step=10000)
    target_db = st.radio("Load results into", ["mysql", "postgresql", "both"],
                         index=["mysql", "postgresql", "both"].index(cfg.db_target), horizontal=True,
                         format_func=lambda d: {"both": "MySQL + PostgreSQL"}.get(d, DB_LABELS.get(d, d)))
    verbose = st.checkbox("Show the engine's own output (Hadoop / Pig / Hive logs)", value=False)
    if st.button(f"Run the {PIPELINE_LABELS[pipeline]} pipeline", type="primary"):
        cmd = [sys.executable, str(ROOT / "etl.py"), "--pipeline", pipeline,
               "--batch-size", str(int(batch_size)), "--db", target_db, "--no-report"] + (["--verbose"] if verbose else [])
        st.code(" ".join(cmd), language="bash")
        box = st.empty()
        lines: list[str] = []
        with st.spinner(f"{PIPELINE_LABELS[pipeline]} pipeline running ..."):
            proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    text=True, errors="replace", bufsize=1,
                                    env={**__import__("os").environ, "COLUMNS": "140"})
            for line in proc.stdout:
                lines.append(line.rstrip("\n"))
                box.code("\n".join(lines[-40:]))
            rc = proc.wait()
        if rc == 0:
            st.success("Run completed and results were written to the database. Open the Report tab.")
        else:
            st.error(f"Run failed (exit code {rc}). See the output above and logs/.")

# ----------------------------------------------------------------------------- report
with tab_report:
    s = store()
    try:
        runs = list_runs(s, 200)
        if not runs:
            st.info("No runs stored yet.")
        else:
            labels = {r["run_id"]: f"{r['run_id']}  [{r['status']}]" for r in runs}
            run_id = st.selectbox("Run", list(labels), format_func=labels.get)
            run = get_run(s, run_id)
            details = json.loads(run["engine_details"] or "{}")
            st.subheader(f"Execution metadata ({DB_LABELS[read_db]})")
            m = st.columns(6)
            m[0].metric("Pipeline", PIPELINE_LABELS.get(run["pipeline"], run["pipeline"]))
            m[1].metric("Runtime (s)", f"{run['runtime_seconds']:.2f}" if run["runtime_seconds"] else "-")
            m[2].metric("Batch size", f"{run['batch_size']:,}")
            m[3].metric("Batches", f"{run['num_batches']} (IDs 1..{run['num_batches']})")
            m[4].metric("Avg batch size", f"{run['avg_batch_size']:,.2f}")
            m[5].metric("Malformed records", f"{run['malformed_records']:,}")
            st.caption(f"Executed at {run['started_at']} | total records {run['total_records']:,} | "
                       f"valid {run['valid_records']:,} | input: {run['input_files']} | "
                       f"runtime = input read -> MySQL commit")
            if details:
                st.caption("Step timings (s): " + ", ".join(f"{k}={v}" for k, v in details.items()
                                                             if v is not None))
            if run["status"] != "SUCCESS":
                st.error(details.get("error", "run failed"))
            else:
                batches = df(get_batches(s, run_id))
                with st.expander("Batches", expanded=False):
                    st.dataframe(batches, hide_index=True, width="stretch")
                    st.bar_chart(batches.set_index("batch_id")["record_count"])
                scope = st.radio("Result scope", ["FINAL", "BATCH"], horizontal=True,
                                 help="FINAL = query over all batches; BATCH = query inside one batch")
                bsel = None
                if scope == "BATCH":
                    bsel = st.selectbox("Batch ID", batches["batch_id"].tolist())
                for q in ("q1", "q2", "q3"):
                    st.subheader(QUERY_NAMES[q])
                    st.caption(f"pipeline={run['pipeline']} | run={run_id} | "
                               f"runtime={run['runtime_seconds']:.2f}s | batch_size={run['batch_size']:,} | "
                               f"avg batch size={run['avg_batch_size']:,.2f} | scope={scope}"
                               + (f" batch {bsel}" if bsel else ""))
                    data = df(get_query(s, run_id, q, scope, bsel))
                    if q == "q3" and not data.empty:
                        data["error_rate"] = data["error_rate"].round(4)
                    st.dataframe(data, hide_index=True, width="stretch")
                    if q == "q1" and not data.empty and scope == "FINAL":
                        st.line_chart(data.pivot_table(index="log_date", columns="status_code",
                                                       values="request_count", aggfunc="sum"))
                    if q == "q3" and not data.empty and scope == "FINAL":
                        hourly = data.groupby("log_hour")[["error_request_count"]].sum()
                        st.bar_chart(hourly)
    finally:
        s.close()

# ----------------------------------------------------------------------------- compare
with tab_compare:
    s = store()
    try:
        bs = st.number_input("Compare runs with batch size", min_value=1000,
                             value=cfg.default_batch_size, step=10000, key="cmp_bs")
        latest = df(latest_per_pipeline(s, int(bs)))
        if latest.empty:
            st.info("No successful runs with this batch size yet.")
        else:
            cols = ["pipeline", "run_id", "runtime_seconds", "batch_size", "num_batches", "avg_batch_size",
                    "total_records", "valid_records", "malformed_records"]
            st.dataframe(latest[cols], hide_index=True, width="stretch")
            st.bar_chart(latest.set_index("pipeline")["runtime_seconds"])
            if st.button("Check result equivalence across these runs"):
                out = subprocess.run([sys.executable, str(ROOT / "tools" / "compare_runs.py"),
                                      "--batch-size", str(int(bs)), "--db", read_db], cwd=ROOT, capture_output=True,
                                     text=True, env={**__import__("os").environ, "COLUMNS": "160"})
                st.code(out.stdout + out.stderr)
    finally:
        s.close()
