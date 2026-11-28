package etl.mr;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Job 2 reducer: keeps the top 20 resource paths of one (scope, batch_id) group,
 * ordered by request_count DESC, resource_path ASC.
 * Output: scope, batch_id, resource_path, request_count, total_bytes, distinct_host_count
 */
public class TopResourcesReducer extends Reducer<Text, Text, NullWritable, Text> {

    static final int TOP_N = 20;

    private static final class Row {
        final String path;
        final long count;
        final String rest;
        Row(String path, long count, String rest) {
            this.path = path;
            this.count = count;
            this.rest = rest;
        }
    }

    /** "Better" rows compare first: higher count, then smaller path. */
    private static final Comparator<Row> RANK =
        Comparator.comparingLong((Row r) -> -r.count).thenComparing(r -> r.path);

    private final Text out = new Text();

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
        // Min-heap on rank: the head is the worst of the current top N.
        PriorityQueue<Row> heap = new PriorityQueue<>(TOP_N + 1, RANK.reversed());
        for (Text v : values) {
            String[] f = v.toString().split("\t", -1);
            heap.add(new Row(f[0], Long.parseLong(f[1]), f[2] + "\t" + f[3]));
            if (heap.size() > TOP_N) {
                heap.poll();
            }
        }
        List<Row> top = new ArrayList<>(heap);
        top.sort(RANK);
        for (Row r : top) {
            out.set(key.toString() + "\t" + r.path + "\t" + r.count + "\t" + r.rest);
            ctx.write(NullWritable.get(), out);
        }
    }
}
