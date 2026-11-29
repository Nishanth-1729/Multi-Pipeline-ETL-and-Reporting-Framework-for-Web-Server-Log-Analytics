# Multi-Pipeline ETL and Reporting Framework for Web Server Log Analytics

DAS 839 NoSQL Systems, End Semester Project.

One tool runs the **same** ETL and analytics workload on the NASA HTTP web-server logs
(Jul + Aug 1995) with a user-selected execution engine. The engine can be **Apache Pig**,
**Hadoop MapReduce**, **MongoDB** or **Apache Hive**. The tool loads the aggregated
results into **MySQL** or **PostgreSQL** (or both in one run, `--db both`), and a reporting
module shows them together with the run's execution metadata from either database.

```
            +---------------------- etl.py / app.py (controller) ---------------------+
 raw .gz -> | stream + cut into batches of N records (unchanged bytes)                 |
            |     |                     |                    |                   |      |
            |   HDFS batch files     HDFS batch files     HDFS batch files     raw_logs  |
            |     v                     v                    v                (MongoDB)  |
            |  Pig Latin script     MapReduce jobs        HiveQL script       aggregation|
            |  (parse, clean, Q1-Q3, batch stats - all inside the engine)     pipelines  |
            |     +---------------------+---------+----------+-------------------+      |
            |                                     v                                     |
            |   MySQL | PostgreSQL | both  (etl_runs, run_batches, q1/q2/q3 tables)        |
            +---------------------------------------------------------------------------+
                                                  v
                              report.py / app.py "Report" tab
```

## Repository layout

| Path | Purpose |
|---|---|
| `etl.py` | CLI entry point: pick the pipeline (menu or `--pipeline`) and the batch size, run the ETL |
| `report.py` | Reporting module: results + execution metadata from MySQL |
| `app.py` | Streamlit UI: run / report / compare |
| `controller/` | batching, engine runners, run orchestration and timing, MySQL/PostgreSQL loaders (`stores.py`), report queries |
| `pipelines/pig/nasa_etl.pig` | Pig pipeline |
| `pipelines/mapreduce/src/etl/mr/*.java` | MapReduce pipeline (2 jobs), built by `build.sh` |
| `pipelines/hive/nasa_etl.hql` | Hive pipeline |
| `pipelines/mongodb/mongo_pipeline.py` | MongoDB aggregation pipelines |
| `sql/schema.sql`, `sql/schema_postgresql.sql` | Relational reporting schema (MySQL and PostgreSQL, same tables) |
| `sql/README.md`, `sql/verify_results.sql` | How results are loaded (the load script is `controller/mysql_store.py`), plus inspection and consistency queries |
| `docs/parsing_spec.md` | The shared parsing, batching and query rules all pipelines implement |
| `tools/compare_runs.py` | Row-by-row equivalence check of the pipelines' stored results |
| `scripts/` | start/stop services, run all pipelines (experiment) |
| `report/report.pdf` | Compact project report |

## Prerequisites (already installed on the development machine)

* Java 8, Hadoop 3.3.6 (single-node HDFS + YARN), Pig 0.17.0, Hive 3.1.3 (Derby metastore),
  MongoDB 8.0, MySQL 8, PostgreSQL 16, Python 3.11 with `pip install -r requirements.txt`
* The environment file `/etc/profile.d/bigdata.sh` (`JAVA_HOME`, `HADOOP_HOME`, `PIG_HOME`,
  `HIVE_HOME`, `PATH`)
* The MapReduce **JobHistory server** must run (`scripts/start_services.sh` starts it).
  Without it, Pig and Hive wait about 30 s of connection retries after every job.
* MongoDB's WiredTiger cache is capped at 1 GB in `/etc/mongod.conf`
  (`storage.wiredTiger.engineConfig.cacheSizeGB: 1`). With the default (half the RAM),
  MongoDB was OOM-killed on the 8 GB machine while YARN containers were running.
* PostgreSQL 16 with a user `etl` owning database `nasa_etl`
  (`CREATE USER etl WITH PASSWORD '...'; CREATE DATABASE nasa_etl OWNER etl;`) and the
  Python driver `psycopg2-binary`.
* A dedicated MySQL user with rights on the `nasa_etl` database, for example:
  `CREATE USER 'etl'@'localhost' IDENTIFIED BY '...'; GRANT ALL ON nasa_etl.* TO 'etl'@'localhost';`

## Setup

```bash
# 1. dataset: the official files, unchanged, in the project root
wget https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz
wget https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz

# 2. configuration (MySQL credentials stay local, the file is git-ignored)
cp config/config.example.ini config/config.ini     # then edit [mysql] / [postgresql] user/password

# 3. services and schema
bash scripts/start_services.sh
python3 etl.py --init-db --db both                 # MySQL and PostgreSQL schemas
```

## Usage

```bash
python3 etl.py                                   # interactive menu: pipeline + batch size
python3 etl.py --pipeline hive --batch-size 100000
python3 etl.py --pipeline mapreduce --db postgresql   # target: mysql | postgresql | both
python3 etl.py --pipeline pig --verbose          # also stream Pig's own output

python3 report.py                                # report of the latest run
python3 report.py --pipeline mongodb --rows 0    # all rows of the latest MongoDB run
python3 report.py --run-id <id> --scope BATCH --batch 7
python3 report.py --list                         # all runs
python3 report.py --compare                      # runtime comparison of the pipelines
python3 report.py --db postgresql                # read from PostgreSQL instead of MySQL

python3 tools/compare_runs.py                    # prove the 4 pipelines give identical results
python3 tools/compare_runs.py --across-db        # MySQL and PostgreSQL hold identical results
bash scripts/run_all_pipelines.sh 100000 postgresql   # full experiment

streamlit run app.py                             # web UI
```

## Key rules (details in `docs/parsing_spec.md`)

* **Batching:** the raw lines are streamed unchanged and cut into batches of N records.
  Batch IDs run 1, 2, … and the last batch may be smaller.
  `avg batch size = total records / non-empty batches`.
* **Parsing:** one regular expression, identical in all engines. Requests without a
  protocol are valid. `-` bytes count as 0. Unparseable lines are counted (per batch)
  as malformed, never silently dropped.
* **Queries:** Q1 daily traffic, Q2 top-20 resources (ties broken by path), and
  Q3 hourly errors (400–599). Each is stored as `FINAL` (all batches) and `BATCH`
  (per batch) rows, every row tagged with pipeline, run_id, batch_id and executed_at.
* **Runtime:** from opening the first input file until the MySQL commit of the results.
