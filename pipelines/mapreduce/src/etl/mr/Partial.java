package etl.mr;

import java.util.HashSet;
import java.util.Set;

/**
 * Mergeable partial aggregate carried as a Text value: "count \t sum \t host host ...".
 *  - stats keys: count = records, sum = malformed records
 *  - Q1 keys:    count = requests, sum = bytes
 *  - Q2 keys:    count = requests, sum = bytes, hosts = distinct requesting hosts
 *  - Q3 keys:    count = requests, sum = error requests, hosts = distinct error hosts
 * Hosts never contain whitespace (they match \S+), so a space is a safe separator.
 */
public final class Partial {
    public long count;
    public long sum;
    public final Set<String> hosts = new HashSet<>();

    public void merge(String value) {
        String[] f = value.split("\t", -1);
        count += Long.parseLong(f[0]);
        sum += Long.parseLong(f[1]);
        if (f.length > 2 && !f[2].isEmpty()) {
            for (String h : f[2].split(" ")) {
                hosts.add(h);
            }
        }
    }

    public String encode() {
        return count + "\t" + sum + "\t" + String.join(" ", hosts);
    }

    public static String of(long count, long sum, String host) {
        return count + "\t" + sum + "\t" + (host == null ? "" : host);
    }
}
