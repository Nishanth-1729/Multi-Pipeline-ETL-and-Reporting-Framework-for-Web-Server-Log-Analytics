package etl.mr;

import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parsed NASA access-log record. Implements the shared rules in docs/parsing_spec.md.
 * parse() returns null for a malformed record; the caller counts it.
 */
public final class LogRecord {

    /** Full log-line pattern (identical in Pig, Hive and MongoDB). */
    public static final Pattern LINE = Pattern.compile(
        "^(\\S+) \\S+ \\S+ \\[(\\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\\d{4})"
        + ":(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})\\] \"(.*)\" (\\d{3}) (\\d+|-)\\s*$");

    /** Request-string pattern: first three whitespace-separated tokens. */
    public static final Pattern REQUEST = Pattern.compile(
        "^\\s*(\\S+)(?:\\s+(\\S+))?(?:\\s+(\\S+))?.*$");

    private static final Map<String, String> MONTHS = new HashMap<>();
    static {
        String[] m = {"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};
        for (int i = 0; i < m.length; i++) {
            MONTHS.put(m[i], String.format("%02d", i + 1));
        }
    }

    public String host;
    public String timestamp;      // YYYY-MM-DD HH:MM:SS (server local time)
    public String tz;             // e.g. -0400
    public String logDate;        // YYYY-MM-DD
    public int logHour;           // 0..23
    public String httpMethod;     // may be ""
    public String resourcePath;   // may be ""
    public String protocolVersion;// may be ""
    public int statusCode;
    public long bytesTransferred; // "-" -> 0

    public boolean isError() {
        return statusCode >= 400 && statusCode <= 599;
    }

    public static LogRecord parse(String line) {
        if (line == null) {
            return null;
        }
        Matcher m = LINE.matcher(line);
        if (!m.find()) {
            return null;
        }
        LogRecord r = new LogRecord();
        r.host = m.group(1);
        r.logDate = m.group(4) + "-" + MONTHS.get(m.group(3)) + "-" + m.group(2);
        r.logHour = Integer.parseInt(m.group(5));
        r.timestamp = r.logDate + " " + m.group(5) + ":" + m.group(6) + ":" + m.group(7);
        r.tz = m.group(8);
        r.statusCode = Integer.parseInt(m.group(10));
        String b = m.group(11);
        r.bytesTransferred = "-".equals(b) ? 0L : Long.parseLong(b);

        String t1 = null, t2 = null, t3 = null;
        Matcher q = REQUEST.matcher(m.group(9));
        if (q.find()) {
            t1 = q.group(1);
            t2 = q.group(2);
            t3 = q.group(3);
        }
        if (t2 == null) {               // zero or one token: the token (if any) is the path
            r.httpMethod = "";
            r.resourcePath = t1 == null ? "" : t1;
            r.protocolVersion = "";
        } else {
            r.httpMethod = t1;
            r.resourcePath = t2;
            r.protocolVersion = t3 == null ? "" : t3;
        }
        return r;
    }
}
