package etl.mr;

import java.io.IOException;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

/**
 * Job 1 reducer: finalises the partial aggregates and writes one named output per dataset.
 *   stats : batch_id, total_records, malformed_records
 *   q1    : scope, batch_id, log_date, status_code, request_count, total_bytes
 *   q2agg : scope, batch_id, resource_path, request_count, total_bytes, distinct_host_count
 *   q3    : scope, batch_id, log_date, log_hour, error_request_count, total_request_count,
 *           error_rate, distinct_error_hosts
 */
public class AggregationReducer extends Reducer<Text, Text, NullWritable, Text> {

    private MultipleOutputs<NullWritable, Text> mos;
    private final Text out = new Text();

    @Override
    protected void setup(Context ctx) {
        mos = new MultipleOutputs<>(ctx);
    }

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
        Partial p = new Partial();
        for (Text v : values) {
            p.merge(v.toString());
        }
        String k = key.toString();
        int tab = k.indexOf('\t');
        String type = k.substring(0, tab);
        String rest = k.substring(tab + 1);
        switch (type) {
            case "S":
                out.set(rest + "\t" + p.count + "\t" + p.sum);
                mos.write("stats", NullWritable.get(), out);
                break;
            case "Q1":
                out.set(rest + "\t" + p.count + "\t" + p.sum);
                mos.write("q1", NullWritable.get(), out);
                break;
            case "Q2":
                out.set(rest + "\t" + p.count + "\t" + p.sum + "\t" + p.hosts.size());
                mos.write("q2agg", NullWritable.get(), out);
                break;
            case "Q3":
                double rate = (double) p.sum / (double) p.count;
                out.set(rest + "\t" + p.sum + "\t" + p.count + "\t" + rate + "\t" + p.hosts.size());
                mos.write("q3", NullWritable.get(), out);
                break;
            default:
                throw new IOException("Unknown key type: " + type);
        }
    }

    @Override
    protected void cleanup(Context ctx) throws IOException, InterruptedException {
        mos.close();
    }
}
