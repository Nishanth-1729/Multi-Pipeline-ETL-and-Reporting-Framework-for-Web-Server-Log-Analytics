package etl.mr;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/** Map-side merge of partial aggregates (counts, sums and distinct-host sets). */
public class AggregationCombiner extends Reducer<Text, Text, Text, Text> {
    private final Text out = new Text();

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
        Partial p = new Partial();
        for (Text v : values) {
            p.merge(v.toString());
        }
        out.set(p.encode());
        ctx.write(key, out);
    }
}
