# Shared ETL Specification (all four pipelines)

This document is the single source of truth for the parsing, cleaning, batching and
query semantics. Pig, MapReduce, MongoDB and Hive each implement **exactly** these rules
in their own language. `tools/compare_runs.py` checks that the outputs are identical.

## 1. Input and batching

* Input: the official, untouched files `NASA_access_log_Jul95.gz` and
  `NASA_access_log_Aug95.gz`, read in that order. Only gzip decompression is done.
* A **record** is one line, terminated by `\n`. The bytes of every line are kept
  unchanged (no trimming, no re-encoding, no filtering).
* The controller cuts the record stream into batches of `N` records
  (`--batch-size`). Batch IDs start at 1 and increase by 1. The last batch may be
  smaller than `N` and still counts as a batch.
* Each batch is handed unchanged to the selected engine:
  * Pig / MapReduce / Hive: one HDFS file per batch, named `batch_00001`, `batch_00002`, …
    The engine derives `batch_id` from the file name.
  * MongoDB: one document per record, `{b: <batch_id>, line: <raw line>}`, inserted
    batch by batch into the `raw_logs` collection.
* `average batch size = total records processed / number of non-empty batches`.
* The raw data contains control bytes inside some request strings (for example `\x01`, `\x0b`,
  `\x16`, `\x7f`), but never `\r`, and of course never `\n` inside a record. Every engine
  therefore reads a record as the *whole* line:
  * Pig: `PigStorage('\n', '-tagFile')`. The newline delimiter can never occur in a record.
  * Hive: `RegexSerDe` with `(?s)^(.*)$`.
  * MapReduce: `TextInputFormat` value. MongoDB: the `line` field.

  A delimiter such as `\x01` would silently cut 7 valid records, and was found and fixed
  while testing on the full dataset.

## 2. Record parsing

A record is **valid** if it matches the log-line pattern below (Java/PCRE syntax), and
**malformed** otherwise. Malformed records are never dropped silently: each engine counts
them per batch, and the count is stored in MySQL (`run_batches.malformed_count`,
`etl_runs.malformed_records`). Malformed records are excluded from Q1–Q3.

```
^(\S+) \S+ \S+ \[(\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\d{4}):(\d{2}):(\d{2}):(\d{2}) ([+-]\d{4})\] "(.*)" (\d{3}) (\d+|-)\s*$
```

| Group | Field | Derived structured field |
|---|---|---|
| 1 | host | `host` |
| 2–4 | day, month name, year | `log_date` = `YYYY-MM-DD` (month name → `01`…`12`) |
| 5 | hour | `log_hour` = integer 0–23 |
| 2–8 | full timestamp | `timestamp` = `YYYY-MM-DD HH:MM:SS` (local server time; zone kept as `tz`) |
| 9 | request string | split further (below) |
| 10 | status | `status_code` (integer) |
| 11 | bytes | `bytes_transferred`: `-` → `0`, else a 64-bit integer |

**Time zone:** all NASA timestamps carry `-0400`. Dates and hours are taken as written
in the log (server local time). No time-zone conversion is applied.

### Request string

The request (group 9) is matched against:

```
^\s*(\S+)(?:\s+(\S+))?(?:\s+(\S+))?.*$
```

giving tokens `t1`, `t2`, `t3` (missing groups are empty).

| Case | http_method | resource_path | protocol_version |
|---|---|---|---|
| no match (empty / blank request) | `''` | `''` | `''` |
| only `t1` (for example `"/index.html"`) | `''` | `t1` | `''` |
| `t1 t2` (for example `"GET /x"`) | `t1` | `t2` | `''` |
| `t1 t2 t3 …` | `t1` | `t2` | `t3` |

Requests without a protocol are **valid**; the missing parts are simply empty
("extracted wherever present").

## 3. Mandatory queries

Every query is computed twice by the engine:

* scope `FINAL`: over all valid records of all batches (the answer to the query);
* scope `BATCH`: the same query restricted to each batch (per-batch view).

**Q1 Daily Traffic Summary:** group by `log_date, status_code`;
`request_count = count(*)`, `total_bytes = sum(bytes_transferred)`.

**Q2 Top Requested Resources:** group by `resource_path`;
`request_count = count(*)`, `total_bytes = sum(bytes)`,
`distinct_host_count = count(distinct host)`. Keep the top 20 ordered by
`request_count DESC, resource_path ASC` (the second key breaks ties deterministically).
For scope `BATCH` the top 20 is computed inside each batch.

**Q3 Hourly Error Analysis:** group by `log_date, log_hour`;
`error_request_count = count(status_code between 400 and 599)`,
`total_request_count = count(*)`,
`error_rate = error_request_count / total_request_count` (IEEE double, not rounded;
reports display 4 decimals), and
`distinct_error_hosts = count(distinct host among error requests)`.
Hours that have no errors still appear, with 0 errors.

## 4. Runtime

The runtime is measured from the moment the controller opens the first input file
until the MySQL transaction holding the final results has committed. It covers staging
batches, all engine jobs, fetching the engine output and loading MySQL. It excludes
the dataset download, software installation, the one-time MapReduce jar build and
report rendering.
