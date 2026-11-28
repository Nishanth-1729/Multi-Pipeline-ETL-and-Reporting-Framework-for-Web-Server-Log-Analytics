package etl.mr;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

/**
 * Job 1 mapper: parses each raw log line of a batch file (batch_00001, ...) and emits
 * partial aggregates for batch statistics and for Q1/Q2/Q3, both for scope BATCH
 * (that batch) and scope FINAL (all batches, batch id 0).
 *
 * Key layout (tab separated):
 *   S  batch
 *   Q1 scope batch log_date status_code
 *   Q2 scope batch resource_path
 *   Q3 scope batch log_date log_hour
 */
public class AggregationMapper extends Mapper<LongWritable, Text, Text, Text> {

    private int batchId;
    private final Text outKey = new Text();
    private final Text outVal = new Text();

    @Override
    protected void setup(Context context) {
        String name = ((FileSplit) context.getInputSplit()).getPath().getName();
        java.util.regex.Matcher m = java.util.regex.Pattern.compile("batch_(\\d+)").matcher(name);
        if (!m.find()) {
            throw new IllegalArgumentException("Input file is not a batch file: " + name);
        }
        batchId = Integer.parseInt(m.group(1));
    }

    private void emit(Context ctx, String key, String value) throws IOException, InterruptedException {
        outKey.set(key);
        outVal.set(value);
        ctx.write(outKey, outVal);
    }

    @Override
    protected void map(LongWritable offset, Text value, Context ctx) throws IOException, InterruptedException {
        LogRecord r = LogRecord.parse(value.toString());
        emit(ctx, "S\t" + batchId, Partial.of(1, r == null ? 1 : 0, null));
        if (r == null) {
            ctx.getCounter("etl", "malformed_records").increment(1);
            return;
        }
        ctx.getCounter("etl", "valid_records").increment(1);
        String[][] scopes = {{"FINAL", "0"}, {"BATCH", Integer.toString(batchId)}};
        for (String[] s : scopes) {
            String sb = s[0] + "\t" + s[1] + "\t";
            emit(ctx, "Q1\t" + sb + r.logDate + "\t" + r.statusCode,
                 Partial.of(1, r.bytesTransferred, null));
            emit(ctx, "Q2\t" + sb + r.resourcePath,
                 Partial.of(1, r.bytesTransferred, r.host));
            emit(ctx, "Q3\t" + sb + r.logDate + "\t" + r.logHour,
                 Partial.of(1, r.isError() ? 1 : 0, r.isError() ? r.host : null));
        }
    }
}
