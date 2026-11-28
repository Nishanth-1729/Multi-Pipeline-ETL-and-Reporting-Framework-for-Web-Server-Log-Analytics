-- =====================================================================
-- Hive pipeline: NASA HTTP log ETL + Q1/Q2/Q3 (rules: docs/parsing_spec.md)
--
-- Variables (passed with --hivevar):
--   db       Hive database
--   input    HDFS directory holding the run's raw batch files batch_00001, ...
--   output   HDFS directory receiving stats/, q1/, q2/, q3/ (tab-separated)
--   reducers number of reducers
-- =====================================================================
SET hive.execution.engine=mr;
SET mapreduce.job.reduces=${hivevar:reducers};
SET hive.exec.mode.local.auto=false;
SET hive.groupby.skewindata=false;
SET hive.cli.print.header=false;

CREATE DATABASE IF NOT EXISTS ${hivevar:db};
USE ${hivevar:db};

-- 1. EXTRACT: an external table over the untouched batch files, one STRING column per line.
--    RegexSerDe with (?s)^(.*)$ maps the complete line to the column. The logs contain
--    control bytes such as \001, so a delimiter-based SerDe would cut some records.
--    Note: regexp_extract returns '' when a pattern does not match and NULL for an unmatched
--    optional group. The request tokens t1..t3 are therefore only extracted when the request
--    pattern matches, so that missing tokens are NULL exactly as in the shared spec.
DROP TABLE IF EXISTS raw_logs;
CREATE EXTERNAL TABLE raw_logs (line STRING)
  ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
  WITH SERDEPROPERTIES ('input.regex' = '(?s)^(.*)$')
  STORED AS TEXTFILE
  LOCATION '${hivevar:input}';

-- 2. TRANSFORM: tag every line with its batch and validity, then parse valid lines.
DROP TABLE IF EXISTS tagged_logs;
CREATE TABLE tagged_logs STORED AS ORC AS
SELECT CAST(regexp_extract(INPUT__FILE__NAME, 'batch_(\\d+)', 1) AS INT) AS batch_id,
       line,
       (line RLIKE '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$') AS is_valid
FROM raw_logs;

DROP TABLE IF EXISTS parsed_logs;
CREATE TABLE parsed_logs STORED AS ORC AS
SELECT batch_id,
       host,
       concat(log_date, ' ', hh, ':', mi, ':', ss)          AS log_ts,
       tz,
       log_date,
       CAST(hh AS INT)                                       AS log_hour,
       CASE WHEN t2 IS NULL THEN '' ELSE t1 END              AS http_method,
       CASE WHEN t2 IS NULL THEN coalesce(t1, '') ELSE t2 END AS resource_path,
       coalesce(t3, '')                                      AS protocol_version,
       status_code,
       bytes_transferred,
       CASE WHEN status_code BETWEEN 400 AND 599 THEN 1 ELSE 0 END AS is_err
FROM (
  SELECT batch_id, host, hh, mi, ss, tz, status_code, bytes_transferred,
         concat(yyyy, '-',
                CASE mon WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03'
                         WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06'
                         WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09'
                         WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' ELSE '12' END,
                '-', dd) AS log_date,
         CASE WHEN req RLIKE '^\\s*(\\S+)(?:\\s+(\\S+))?(?:\\s+(\\S+))?.*$'
              THEN regexp_extract(req, '^\\s*(\\S+)(?:\\s+(\\S+))?(?:\\s+(\\S+))?.*$', 1) END AS t1,
         CASE WHEN req RLIKE '^\\s*(\\S+)(?:\\s+(\\S+))?(?:\\s+(\\S+))?.*$'
              THEN regexp_extract(req, '^\\s*(\\S+)(?:\\s+(\\S+))?(?:\\s+(\\S+))?.*$', 2) END AS t2,
         CASE WHEN req RLIKE '^\\s*(\\S+)(?:\\s+(\\S+))?(?:\\s+(\\S+))?.*$'
              THEN regexp_extract(req, '^\\s*(\\S+)(?:\\s+(\\S+))?(?:\\s+(\\S+))?.*$', 3) END AS t3
  FROM (
    SELECT batch_id,
           regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 1)  AS host,
           regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 2)  AS dd,
           regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 3)  AS mon,
           regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 4)  AS yyyy,
           regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 5)  AS hh,
           regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 6)  AS mi,
           regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 7)  AS ss,
           regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 8)  AS tz,
           regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 9)  AS req,
           CAST(regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 10) AS INT) AS status_code,
           CASE WHEN regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 11) = '-'
                THEN CAST(0 AS BIGINT)
                ELSE CAST(regexp_extract(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$', 11) AS BIGINT)
           END AS bytes_transferred
    FROM tagged_logs
    WHERE is_valid
  ) x
) y;

-- 3. QUERIES (results written as tab-separated files for the MySQL loader) ---------

-- Batch statistics
INSERT OVERWRITE DIRECTORY '${hivevar:output}/stats'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT batch_id, COUNT(*), SUM(CASE WHEN is_valid THEN 0 ELSE 1 END)
FROM tagged_logs
GROUP BY batch_id;

-- Q1 Daily Traffic Summary
INSERT OVERWRITE DIRECTORY '${hivevar:output}/q1'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT * FROM (
  SELECT 'FINAL' AS scope, 0 AS batch_id, log_date, status_code,
         COUNT(*) AS request_count, SUM(bytes_transferred) AS total_bytes
  FROM parsed_logs GROUP BY log_date, status_code
  UNION ALL
  SELECT 'BATCH' AS scope, batch_id, log_date, status_code,
         COUNT(*) AS request_count, SUM(bytes_transferred) AS total_bytes
  FROM parsed_logs GROUP BY batch_id, log_date, status_code
) u;

-- Q2 Top Requested Resources (top 20 by request_count DESC, resource_path ASC)
INSERT OVERWRITE DIRECTORY '${hivevar:output}/q2'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT scope, batch_id, resource_path, request_count, total_bytes, distinct_host_count
FROM (
  SELECT a.*, ROW_NUMBER() OVER (PARTITION BY scope, batch_id
                                 ORDER BY request_count DESC, resource_path ASC) AS rn
  FROM (
    SELECT 'FINAL' AS scope, 0 AS batch_id, resource_path,
           COUNT(*) AS request_count, SUM(bytes_transferred) AS total_bytes,
           COUNT(DISTINCT host) AS distinct_host_count
    FROM parsed_logs GROUP BY resource_path
    UNION ALL
    SELECT 'BATCH' AS scope, batch_id, resource_path,
           COUNT(*) AS request_count, SUM(bytes_transferred) AS total_bytes,
           COUNT(DISTINCT host) AS distinct_host_count
    FROM parsed_logs GROUP BY batch_id, resource_path
  ) a
) r
WHERE rn <= 20;

-- Q3 Hourly Error Analysis (errors = status 400..599)
INSERT OVERWRITE DIRECTORY '${hivevar:output}/q3'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT * FROM (
  SELECT 'FINAL' AS scope, 0 AS batch_id, log_date, log_hour,
         SUM(is_err) AS error_request_count, COUNT(*) AS total_request_count,
         CAST(SUM(is_err) AS DOUBLE) / CAST(COUNT(*) AS DOUBLE) AS error_rate,
         COUNT(DISTINCT CASE WHEN is_err = 1 THEN host END) AS distinct_error_hosts
  FROM parsed_logs GROUP BY log_date, log_hour
  UNION ALL
  SELECT 'BATCH' AS scope, batch_id, log_date, log_hour,
         SUM(is_err) AS error_request_count, COUNT(*) AS total_request_count,
         CAST(SUM(is_err) AS DOUBLE) / CAST(COUNT(*) AS DOUBLE) AS error_rate,
         COUNT(DISTINCT CASE WHEN is_err = 1 THEN host END) AS distinct_error_hosts
  FROM parsed_logs GROUP BY batch_id, log_date, log_hour
) u;
