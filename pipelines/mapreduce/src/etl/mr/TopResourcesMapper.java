package etl.mr;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Job 2 mapper: reads the q2agg rows of job 1
 * (scope, batch_id, resource_path, request_count, total_bytes, distinct_host_count)
 * and groups them by (scope, batch_id) so the reducer can select the top 20 per group.
 */
public class TopResourcesMapper extends Mapper<LongWritable, Text, Text, Text> {
    private final Text outKey = new Text();
    private final Text outVal = new Text();

    @Override
    protected void map(LongWritable offset, Text value, Context ctx) throws IOException, InterruptedException {
        String line = value.toString();
        String[] f = line.split("\t", -1);
        outKey.set(f[0] + "\t" + f[1]);
        outVal.set(f[2] + "\t" + f[3] + "\t" + f[4] + "\t" + f[5]);
        ctx.write(outKey, outVal);
    }
}
