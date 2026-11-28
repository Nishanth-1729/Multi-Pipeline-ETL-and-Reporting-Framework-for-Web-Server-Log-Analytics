package etl.mr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.LazyOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * MapReduce pipeline driver.
 *
 * Usage: hadoop jar nasa-etl-mr.jar etl.mr.NasaEtlDriver <hdfs batch dir> <hdfs output dir> [reducers]
 *
 *   Job 1 (aggregate): parse + batch stats + Q1 + Q3 + Q2 per-path aggregates   -> <out>/agg
 *   Job 2 (top20)    : top 20 resource paths per (scope, batch)                -> <out>/top
 */
public class NasaEtlDriver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: NasaEtlDriver <input dir> <output dir> [reducers]");
            return 2;
        }
        Path input = new Path(args[0]);
        Path output = new Path(args[1]);
        int reducers = args.length > 2 ? Integer.parseInt(args[2]) : 4;
        Path aggOut = new Path(output, "agg");
        Path topOut = new Path(output, "top");

        Configuration conf = getConf();
        FileSystem fs = output.getFileSystem(conf);
        if (fs.exists(output)) {
            fs.delete(output, true);
        }

        // ---------------- Job 1: parse + aggregate ----------------
        Job agg = Job.getInstance(conf, "nasa-etl-mr: parse+aggregate");
        agg.setJarByClass(NasaEtlDriver.class);
        agg.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(agg, input);   // contains only batch_NNNNN files
        agg.setMapperClass(AggregationMapper.class);
        agg.setCombinerClass(AggregationCombiner.class);
        agg.setReducerClass(AggregationReducer.class);
        agg.setMapOutputKeyClass(Text.class);
        agg.setMapOutputValueClass(Text.class);
        agg.setOutputKeyClass(NullWritable.class);
        agg.setOutputValueClass(Text.class);
        agg.setNumReduceTasks(reducers);
        LazyOutputFormat.setOutputFormatClass(agg, TextOutputFormat.class);
        for (String name : new String[] {"stats", "q1", "q2agg", "q3"}) {
            MultipleOutputs.addNamedOutput(agg, name, TextOutputFormat.class, NullWritable.class, Text.class);
        }
        FileOutputFormat.setOutputPath(agg, aggOut);
        if (!agg.waitForCompletion(true)) {
            System.err.println("Job 1 (aggregate) failed");
            return 1;
        }
        long malformed = agg.getCounters().findCounter("etl", "malformed_records").getValue();
        long valid = agg.getCounters().findCounter("etl", "valid_records").getValue();
        System.out.println("ETL_COUNTERS valid=" + valid + " malformed=" + malformed);

        // ---------------- Job 2: top 20 resources ----------------
        Job top = Job.getInstance(conf, "nasa-etl-mr: top20 resources");
        top.setJarByClass(NasaEtlDriver.class);
        top.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(top, new Path(aggOut, "q2agg-r-*"));
        top.setMapperClass(TopResourcesMapper.class);
        top.setReducerClass(TopResourcesReducer.class);
        top.setMapOutputKeyClass(Text.class);
        top.setMapOutputValueClass(Text.class);
        top.setOutputKeyClass(NullWritable.class);
        top.setOutputValueClass(Text.class);
        top.setNumReduceTasks(Math.max(1, reducers / 2));
        top.setOutputFormatClass(TextOutputFormat.class);
        FileOutputFormat.setOutputPath(top, topOut);
        if (!top.waitForCompletion(true)) {
            System.err.println("Job 2 (top20) failed");
            return 1;
        }
        return 0;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new NasaEtlDriver(), args));
    }
}
