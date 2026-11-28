/*
 * Pig pipeline: NASA HTTP log ETL + Q1/Q2/Q3 (rules: docs/parsing_spec.md)
 *
 * Parameters:
 *   INPUT   HDFS directory holding the run's raw batch files batch_00001, batch_00002, ...
 *   OUTPUT  HDFS directory receiving stats/, q1/, q2/, q3/ (tab-separated)
 *   PARALLEL number of reducers
 */
SET job.name 'nasa-etl-pig';
SET default_parallel $PARALLEL;

-- 1. EXTRACT: raw lines, tagged with their batch file name. The field delimiter is the
--    newline itself: records are already split at '\n', so a record can never contain it
--    and every line stays one unchanged field. (The logs DO contain other control bytes
--    such as \u0001, so no other delimiter is safe.)
raw = LOAD '$INPUT' USING PigStorage('\n', '-tagFile') AS (fname:chararray, line:chararray);

withb = FOREACH raw GENERATE
            (int) REGEX_EXTRACT(fname, 'batch_(\\d+)', 1) AS batch_id,
            REGEX_EXTRACT_ALL(line, '^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] "(.*)" (\\d{3}) (\\d+|-)\\s*$') AS m;

flagged = FOREACH withb GENERATE batch_id, (m IS NULL ? 1 : 0) AS malformed, m;

-- Batch statistics (records and malformed records per batch).
stats_g = GROUP flagged BY batch_id;
stats   = FOREACH stats_g GENERATE group AS batch_id, COUNT_STAR(flagged) AS total_records,
                                   SUM(flagged.malformed) AS malformed_records;
STORE stats INTO '$OUTPUT/stats' USING PigStorage('\t');

-- 2. TRANSFORM: structured fields for valid records only.
good = FILTER flagged BY m IS NOT NULL;
f = FOREACH good GENERATE batch_id, FLATTEN(m) AS (host:chararray, dd:chararray, mon:chararray,
        yyyy:chararray, hh:chararray, mi:chararray, ss:chararray, tz:chararray, req:chararray,
        status:chararray, bytes:chararray);

p1 = FOREACH f GENERATE
        batch_id, host, tz,
        CONCAT(yyyy, '-', (CASE mon WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03'
                                    WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06'
                                    WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09'
                                    WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' ELSE '12' END), '-', dd) AS log_date,
        hh, mi, ss,
        (int) hh AS log_hour,
        (int) status AS status_code,
        (bytes == '-' ? 0L : (long) bytes) AS bytes_transferred,
        REGEX_EXTRACT(req, '^\\s*(\\S+)(?:\\s+(\\S+))?(?:\\s+(\\S+))?.*$', 1) AS t1,
        REGEX_EXTRACT(req, '^\\s*(\\S+)(?:\\s+(\\S+))?(?:\\s+(\\S+))?.*$', 2) AS t2,
        REGEX_EXTRACT(req, '^\\s*(\\S+)(?:\\s+(\\S+))?(?:\\s+(\\S+))?.*$', 3) AS t3;

parsed = FOREACH p1 GENERATE
        batch_id,
        host,
        CONCAT(log_date, ' ', hh, ':', mi, ':', ss) AS log_ts,
        tz,
        log_date,
        log_hour,
        (t2 IS NULL ? '' : t1) AS http_method,
        (t2 IS NULL ? (t1 IS NULL ? '' : t1) : t2) AS resource_path,
        (t3 IS NULL ? '' : t3) AS protocol_version,
        status_code,
        bytes_transferred,
        ((status_code >= 400 AND status_code <= 599) ? 1 : 0) AS is_err;

-- 3. QUERIES ------------------------------------------------------------------

-- Q1 Daily Traffic Summary
q1f_g = GROUP parsed BY (log_date, status_code);
q1f   = FOREACH q1f_g GENERATE 'FINAL', 0, group.log_date, group.status_code,
                               COUNT_STAR(parsed), SUM(parsed.bytes_transferred);
q1b_g = GROUP parsed BY (batch_id, log_date, status_code);
q1b   = FOREACH q1b_g GENERATE 'BATCH', group.batch_id, group.log_date, group.status_code,
                               COUNT_STAR(parsed), SUM(parsed.bytes_transferred);
q1 = UNION q1f, q1b;
STORE q1 INTO '$OUTPUT/q1' USING PigStorage('\t');

-- Q2 Top Requested Resources (top 20 by request_count DESC, resource_path ASC)
q2f_g = GROUP parsed BY resource_path;
q2f_a = FOREACH q2f_g {
            h = DISTINCT parsed.host;
            GENERATE group AS resource_path, COUNT_STAR(parsed) AS request_count,
                     SUM(parsed.bytes_transferred) AS total_bytes, COUNT_STAR(h) AS distinct_host_count;
        };
q2f_o = ORDER q2f_a BY request_count DESC, resource_path ASC;
q2f_l = LIMIT q2f_o 20;
q2f   = FOREACH q2f_l GENERATE 'FINAL', 0, resource_path, request_count, total_bytes, distinct_host_count;

q2b_g = GROUP parsed BY (batch_id, resource_path);
q2b_a = FOREACH q2b_g {
            h = DISTINCT parsed.host;
            GENERATE group.batch_id AS batch_id, group.resource_path AS resource_path,
                     COUNT_STAR(parsed) AS request_count, SUM(parsed.bytes_transferred) AS total_bytes,
                     COUNT_STAR(h) AS distinct_host_count;
        };
q2b_gb = GROUP q2b_a BY batch_id;
q2b_t  = FOREACH q2b_gb {
             o = ORDER q2b_a BY request_count DESC, resource_path ASC;
             l = LIMIT o 20;
             GENERATE FLATTEN(l);
         };
q2b = FOREACH q2b_t GENERATE 'BATCH', $0, $1, $2, $3, $4;
q2  = UNION q2f, q2b;
STORE q2 INTO '$OUTPUT/q2' USING PigStorage('\t');

-- Q3 Hourly Error Analysis (errors = status 400..599)
q3f_g = GROUP parsed BY (log_date, log_hour);
q3f   = FOREACH q3f_g {
            e  = FILTER parsed BY is_err == 1;
            eh = DISTINCT e.host;
            GENERATE 'FINAL', 0, group.log_date, group.log_hour,
                     COUNT_STAR(e), COUNT_STAR(parsed),
                     (double) COUNT_STAR(e) / (double) COUNT_STAR(parsed),
                     COUNT_STAR(eh);
        };
q3b_g = GROUP parsed BY (batch_id, log_date, log_hour);
q3b   = FOREACH q3b_g {
            e  = FILTER parsed BY is_err == 1;
            eh = DISTINCT e.host;
            GENERATE 'BATCH', group.batch_id, group.log_date, group.log_hour,
                     COUNT_STAR(e), COUNT_STAR(parsed),
                     (double) COUNT_STAR(e) / (double) COUNT_STAR(parsed),
                     COUNT_STAR(eh);
        };
q3 = UNION q3f, q3b;
STORE q3 INTO '$OUTPUT/q3' USING PigStorage('\t');
