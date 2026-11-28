"""
Execution back-ends. Each engine runs the complete ETL (parse, clean, batch statistics,
Q1, Q2, Q3) in its own technology and returns rows in one common layout:

  stats : [batch_id, total_records, malformed_records]
  q1    : [scope, batch_id, log_date, status_code, request_count, total_bytes]
  q2    : [scope, batch_id, resource_path, request_count, total_bytes, distinct_host_count]
  q3    : [scope, batch_id, log_date, log_hour, error_request_count, total_request_count,
           error_rate, distinct_error_hosts]

scope is FINAL (all batches, batch_id 0) or BATCH (that batch).
"""
from __future__ import annotations

import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable

from .batcher import BatchInfo, iter_raw_batches, stage_batches_to_dir
from .config import PROJECT_ROOT, Config, stack_environment

PIG_SCRIPT = PROJECT_ROOT / "pipelines" / "pig" / "nasa_etl.pig"
HIVE_SCRIPT = PROJECT_ROOT / "pipelines" / "hive" / "nasa_etl.hql"
MR_DIR = PROJECT_ROOT / "pipelines" / "mapreduce"
MR_JAR = MR_DIR / "build" / "nasa-etl-mr.jar"

Log = Callable[[str], None]


class EngineError(RuntimeError):
    pass


# ----------------------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------------------
def run_cmd(cmd: list[str], log_file: Path, log: Log, verbose: bool, cwd: Path | None = None) -> None:
    """Runs an engine command, tee-ing its output to log_file (and the console if verbose)."""
    log(f"$ {' '.join(cmd)}")
    log_file.parent.mkdir(parents=True, exist_ok=True)
    with open(log_file, "a", encoding="utf-8", errors="replace") as lf:
        lf.write(f"\n$ {' '.join(cmd)}\n")
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                env=stack_environment(), cwd=str(cwd) if cwd else None,
                                text=True, errors="replace", bufsize=1)
        assert proc.stdout is not None
        for line in proc.stdout:
            lf.write(line)
            if verbose:
                sys.stdout.write("    " + line)
                sys.stdout.flush()
        rc = proc.wait()
    if rc != 0:
        raise EngineError(f"command failed with exit code {rc}: {' '.join(cmd)}\n"
                          f"see log: {log_file}")


def read_tsv_dir(path: Path, patterns: tuple[str, ...]) -> list[list[str]]:
    rows: list[list[str]] = []
    files = sorted({f for pat in patterns for f in path.glob(pat) if f.is_file()})
    for f in files:
        if f.name.startswith(("_", ".")) or f.suffix == ".crc":
            continue
        with open(f, "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.rstrip("\n")
                if line:
                    rows.append(line.split("\t"))
    return rows


def typed_output(raw: dict[str, list[list]]) -> dict[str, list[list]]:
    """Converts engine output (strings or native values) to typed rows, validating the layout."""
    def check(name, row, n):
        if len(row) != n:
            raise EngineError(f"{name}: expected {n} columns, got {len(row)}: {row!r}")
        if any(v is None or v == "\\N" for v in row):
            raise EngineError(f"{name}: NULL value in engine output: {row!r}")

    out = {"stats": [], "q1": [], "q2": [], "q3": []}
    for r in raw["stats"]:
        check("stats", r, 3)
        out["stats"].append([int(r[0]), int(r[1]), int(r[2])])
    for r in raw["q1"]:
        check("q1", r, 6)
        out["q1"].append([str(r[0]), int(r[1]), str(r[2]), int(r[3]), int(r[4]), int(r[5])])
    for r in raw["q2"]:
        check("q2", r, 6)
        out["q2"].append([str(r[0]), int(r[1]), str(r[2]), int(r[3]), int(r[4]), int(r[5])])
    for r in raw["q3"]:
        check("q3", r, 8)
        out["q3"].append([str(r[0]), int(r[1]), str(r[2]), int(r[3]), int(r[4]), int(r[5]),
                          float(r[6]), int(r[7])])
    out["stats"].sort()
    return out


# ----------------------------------------------------------------------------------
# engines
# ----------------------------------------------------------------------------------
class Engine:
    name = "base"

    def __init__(self, cfg: Config, run_id: str, work: Path, log: Log, verbose: bool):
        self.cfg, self.run_id, self.work, self.log, self.verbose = cfg, run_id, work, log, verbose
        self.timings: dict[str, float] = {}
        self.log_file = PROJECT_ROOT / "logs" / run_id / f"{self.name}.log"

    def _timed(self, key: str, fn, *a, **kw):
        t0 = time.perf_counter()
        try:
            return fn(*a, **kw)
        finally:
            self.timings[key] = round(time.perf_counter() - t0, 3)

    # One-time preparation that is *not* part of the measured runtime (build, connectivity).
    def prepare(self) -> None:
        pass

    def execute(self, files: list[Path], batch_size: int, limit: int | None) -> tuple[list[BatchInfo], dict]:
        raise NotImplementedError

    def cleanup(self) -> None:
        pass


class HadoopEngine(Engine):
    """Common part of Pig, MapReduce and Hive: batches are staged as files on HDFS."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.hdfs_run = f"{self.cfg.hdfs_base}/{self.run_id}"
        self.hdfs_in = f"{self.hdfs_run}/input"
        self.hdfs_out = f"{self.hdfs_run}/output"

    def hdfs(self, *args: str) -> None:
        run_cmd(["hdfs", "dfs", *args], self.log_file, self.log, self.verbose)

    def prepare(self) -> None:
        try:
            run_cmd(["hdfs", "dfs", "-mkdir", "-p", self.cfg.hdfs_base], self.log_file, self.log, False)
        except EngineError as e:
            raise EngineError("HDFS is not reachable. Start the services first: "
                              "bash scripts/start_services.sh") from e

    def stage(self, files, batch_size, limit) -> list[BatchInfo]:
        local = self.work / "batches"
        self.log(f"Streaming raw input into batches of {batch_size:,} records ...")
        infos = self._timed("stage_local_s", stage_batches_to_dir, files, batch_size, local, limit)
        self.log(f"  {len(infos)} batches, {sum(i.record_count for i in infos):,} records -> HDFS {self.hdfs_in}")
        self._timed("stage_hdfs_s", self._put, local)
        return infos

    def _put(self, local: Path) -> None:
        self.hdfs("-mkdir", "-p", self.hdfs_run)
        self.hdfs("-put", "-f", str(local), self.hdfs_in)

    def fetch(self) -> Path:
        local_out = self.work / "output"
        if local_out.exists():
            shutil.rmtree(local_out)
        self._timed("fetch_s", self.hdfs, "-get", self.hdfs_out, str(local_out))
        return local_out

    def execute(self, files, batch_size, limit):
        infos = self.stage(files, batch_size, limit)
        self.log(f"Running the {self.name} pipeline on HDFS/YARN ...")
        self._timed("engine_s", self.run_engine)
        out = self.fetch()
        return infos, typed_output(self.read_output(out))

    def run_engine(self) -> None:
        raise NotImplementedError

    def read_output(self, out: Path) -> dict:
        raise NotImplementedError

    def cleanup(self) -> None:
        # Remove the staged raw copies (outputs are kept on HDFS for inspection).
        try:
            run_cmd(["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", self.hdfs_in],
                    self.log_file, self.log, False)
        except EngineError:
            pass


class PigEngine(HadoopEngine):
    name = "pig"

    def run_engine(self):
        run_cmd(["pig", "-x", "mapreduce", "-l", str(self.work),
                 "-param", f"INPUT={self.hdfs_in}", "-param", f"OUTPUT={self.hdfs_out}",
                 "-param", f"PARALLEL={self.cfg.mr_reducers}", "-f", str(PIG_SCRIPT)],
                self.log_file, self.log, self.verbose, cwd=self.work)

    def read_output(self, out):
        pat = ("part-*",)
        return {k: read_tsv_dir(out / k, pat) for k in ("stats", "q1", "q2", "q3")}


class MapReduceEngine(HadoopEngine):
    name = "mapreduce"

    def prepare(self):
        super().prepare()
        sources = list((MR_DIR / "src").rglob("*.java"))
        if not MR_JAR.exists() or any(s.stat().st_mtime > MR_JAR.stat().st_mtime for s in sources):
            self.log("Building the MapReduce jar (not part of the measured runtime) ...")
            run_cmd(["bash", str(MR_DIR / "build.sh")], self.log_file, self.log, self.verbose)

    def run_engine(self):
        run_cmd(["hadoop", "jar", str(MR_JAR), "etl.mr.NasaEtlDriver",
                 self.hdfs_in, self.hdfs_out, str(self.cfg.mr_reducers)],
                self.log_file, self.log, self.verbose)

    def read_output(self, out):
        agg = out / "agg"
        return {"stats": read_tsv_dir(agg, ("stats-r-*",)),
                "q1": read_tsv_dir(agg, ("q1-r-*",)),
                "q2": read_tsv_dir(out / "top", ("part-r-*",)),
                "q3": read_tsv_dir(agg, ("q3-r-*",))}


class HiveEngine(HadoopEngine):
    name = "hive"

    def run_engine(self):
        run_cmd(["hive", "--hiveconf", "hive.root.logger=WARN,console",
                 "--hivevar", f"db={self.cfg.hive_db}",
                 "--hivevar", f"input={self.hdfs_in}",
                 "--hivevar", f"output={self.hdfs_out}",
                 "--hivevar", f"reducers={self.cfg.mr_reducers}",
                 "-f", str(HIVE_SCRIPT)],
                self.log_file, self.log, self.verbose, cwd=self.work)

    def read_output(self, out):
        pat = ("0*",)
        return {k: read_tsv_dir(out / k, pat) for k in ("stats", "q1", "q2", "q3")}


class MongoEngine(Engine):
    name = "mongodb"

    def prepare(self):
        sys.path.insert(0, str(PROJECT_ROOT / "pipelines" / "mongodb"))
        from mongo_pipeline import MongoPipeline  # noqa: E402
        self.mp = MongoPipeline(self.cfg.mongo_uri, self.cfg.mongo_db)
        try:
            self.mp.ping()
        except Exception as e:  # pragma: no cover
            raise EngineError(f"MongoDB is not reachable at {self.cfg.mongo_uri}: {e}") from e
        self.mp.reset()

    def execute(self, files, batch_size, limit):
        self.log(f"Streaming raw input into MongoDB in batches of {batch_size:,} records ...")
        infos: list[BatchInfo] = []

        def load():
            for batch_id, lines in iter_raw_batches(files, batch_size, limit):
                self.mp.load_batch(batch_id, [b.decode("utf-8", "replace") for b in lines])
                infos.append(BatchInfo(batch_id, len(lines)))
                if self.verbose:
                    self.log(f"  loaded batch {batch_id} ({len(lines):,} records)")
        self._timed("stage_mongo_s", load)
        self.log(f"  {len(infos)} batches, {sum(i.record_count for i in infos):,} raw records in MongoDB")
        self.log("Running the aggregation pipelines inside MongoDB ...")
        raw = self._timed("engine_s", self.mp.run_queries)
        return infos, typed_output(raw)

    def cleanup(self) -> None:
        # Drop the multi-million-document working collections so MongoDB releases its cache
        # memory (results are already in MySQL). Runs after the runtime measurement.
        try:
            self.mp.reset()
        except Exception:
            pass


ENGINES = {"pig": PigEngine, "mapreduce": MapReduceEngine, "mongodb": MongoEngine, "hive": HiveEngine}
