"""Configuration loading and environment setup for the ETL tool."""
from __future__ import annotations

import configparser
import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CONFIG_FILE = PROJECT_ROOT / "config" / "config.ini"
EXAMPLE_FILE = PROJECT_ROOT / "config" / "config.example.ini"

PIPELINES = ["pig", "mapreduce", "mongodb", "hive"]
PIPELINE_LABELS = {
    "pig": "Apache Pig",
    "mapreduce": "Hadoop MapReduce",
    "mongodb": "MongoDB",
    "hive": "Apache Hive",
}

# Default locations of the big-data stack (same as /etc/profile.d/bigdata.sh).
STACK_ENV = {
    "JAVA_HOME": "/usr/lib/jvm/java-8-openjdk-amd64",
    "HADOOP_HOME": "/opt/hadoop",
    "PIG_HOME": "/opt/pig",
    "HIVE_HOME": "/opt/hive",
}


@dataclass
class Config:
    mysql: dict
    postgresql: dict
    db_target: str            # mysql | postgresql | both
    input_files: list[Path]
    default_batch_size: int
    work_dir: Path
    hdfs_base: str
    mr_reducers: int
    hive_db: str
    mongo_uri: str
    mongo_db: str
    raw: configparser.ConfigParser = field(repr=False, default=None)


def load_config(path: Path | None = None) -> Config:
    path = Path(path) if path else CONFIG_FILE
    if not path.exists():
        raise SystemExit(
            f"Configuration file not found: {path}\n"
            f"Create it with:  cp {EXAMPLE_FILE.relative_to(PROJECT_ROOT)} "
            f"{CONFIG_FILE.relative_to(PROJECT_ROOT)}  and set your MySQL user/password.")
    # interpolation=None: values (e.g. passwords containing '%') are taken literally.
    cp = configparser.ConfigParser(interpolation=None)
    cp.read(path)

    def resolve(p: str) -> Path:
        q = Path(p.strip())
        return q if q.is_absolute() else PROJECT_ROOT / q

    return Config(
        mysql={
            "host": cp.get("mysql", "host", fallback="localhost"),
            "port": cp.getint("mysql", "port", fallback=3306),
            "user": cp.get("mysql", "user"),
            "password": cp.get("mysql", "password", fallback=""),
            "database": cp.get("mysql", "database", fallback="nasa_etl"),
        },
        postgresql={
            "host": cp.get("postgresql", "host", fallback="localhost"),
            "port": cp.getint("postgresql", "port", fallback=5432),
            "user": cp.get("postgresql", "user", fallback="etl"),
            "password": cp.get("postgresql", "password", fallback=""),
            "database": cp.get("postgresql", "database", fallback="nasa_etl"),
        },
        db_target=cp.get("database", "target", fallback="mysql").strip().lower(),
        input_files=[resolve(f) for f in cp.get("input", "files").split(",") if f.strip()],
        default_batch_size=cp.getint("run", "default_batch_size", fallback=100000),
        work_dir=resolve(cp.get("run", "work_dir", fallback="work")),
        hdfs_base=cp.get("hadoop", "hdfs_base", fallback="/nasa_etl/runs").rstrip("/"),
        mr_reducers=cp.getint("hadoop", "mr_reducers", fallback=4),
        hive_db=cp.get("hive", "database", fallback="nasa_etl"),
        mongo_uri=cp.get("mongodb", "uri", fallback="mongodb://localhost:27017"),
        mongo_db=cp.get("mongodb", "database", fallback="nasa_etl"),
        raw=cp,
    )


def stack_environment() -> dict:
    """Environment for engine sub-processes: the Java 8 / Hadoop / Pig / Hive stack on PATH."""
    env = dict(os.environ)
    for k, v in STACK_ENV.items():
        env.setdefault(k, v)
    env.setdefault("HADOOP_CONF_DIR", env["HADOOP_HOME"] + "/etc/hadoop")
    env.setdefault("HADOOP_MAPRED_HOME", env["HADOOP_HOME"])
    extra = [env["JAVA_HOME"] + "/bin", env["HADOOP_HOME"] + "/bin", env["HADOOP_HOME"] + "/sbin",
             env["PIG_HOME"] + "/bin", env["HIVE_HOME"] + "/bin"]
    env["PATH"] = ":".join(extra + [env.get("PATH", "")])
    return env
