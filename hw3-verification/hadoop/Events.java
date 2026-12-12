import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public final class Events {
    private static final String[] TYPES = {"view", "click", "add_to_cart", "purchase", "refund"};
    private static final Set<String> VALID_TYPES = Set.of(TYPES);
    private static final long MIN_BYTES = 200L * 1024 * 1024;
    private static final String TIMESTAMP = "2026-10-01T00:00:00Z";
    enum Input { INVALID_ROWS }

    private static void seed(Configuration conf, Path input) throws IOException {
        try (FileSystem fs = input.getFileSystem(conf)) {
            if (fs.exists(input)) {
                if (fs.getFileStatus(input).getLen() < MIN_BYTES) {
                    throw new IOException("Existing input is smaller than 200 MiB: " + input);
                }
                System.out.println("Existing input: " + fs.getFileStatus(input).getLen() + " bytes");
                return;
            }
            fs.mkdirs(input.getParent());
            Path pending = input.suffix(".pending");
            long bytes = 0;
            long rows = 0;
            long invalid = 0;
            try (BufferedWriter out = new BufferedWriter(
                    new OutputStreamWriter(fs.create(pending, true), StandardCharsets.UTF_8), 128 * 1024)) {
                while (bytes < MIN_BYTES) {
                    rows++;
                    String line;
                    if (rows % 10_000 == 0) {
                        line = "broken,row\n";
                        invalid++;
                    } else {
                        int cents = (int) (rows % 10_000);
                        line = rows + "," + (1 + rows % 100_000) + "," + TYPES[(int) (rows % TYPES.length)]
                                + "," + TIMESTAMP + "," + cents / 100 + "."
                                + Integer.toString(cents % 100 + 100).substring(1) + "\n";
                    }
                    out.write(line);
                    bytes += line.length(); // Every generated character is ASCII.
                }
            }
            if (!fs.rename(pending, input)) {
                throw new IOException("Could not publish HDFS input " + input);
            }
            System.out.printf("Seeded %s: %d bytes, %d rows, %d invalid%n", input, bytes, rows, invalid);
        }
    }

    public static final class ParseEvents extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable offset, Text row, Context context)
                throws IOException, InterruptedException {
            String[] fields = row.toString().split(",", -1);
            long cents;
            try {
                if (fields.length != 5 || !VALID_TYPES.contains(fields[2])
                        || Long.parseLong(fields[0]) < 1 || Long.parseLong(fields[1]) < 1) {
                    throw new IllegalArgumentException("Invalid event fields");
                }
                Instant.parse(fields[3]);
                cents = new BigDecimal(fields[4]).movePointRight(2).longValueExact();
            } catch (IllegalArgumentException | ArithmeticException | java.time.DateTimeException invalid) {
                context.getCounter(Input.INVALID_ROWS).increment(1);
                return;
            }
            context.write(new Text(fields[2]), new Text("1," + cents));
        }
    }

    public static final class SumEvents extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text type, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            long count = 0;
            long cents = 0;
            for (Text value : values) {
                String[] pair = value.toString().split(",", 2);
                count = Math.addExact(count, Long.parseLong(pair[0]));
                cents = Math.addExact(cents, Long.parseLong(pair[1]));
            }
            context.write(type, new Text(count + "," + cents));
        }
    }

    private static boolean aggregate(Configuration conf, String mode, Path input, Path output)
            throws Exception {
        if (!mode.equals("on") && !mode.equals("off")) {
            throw new IllegalArgumentException("Expected combiner mode on or off");
        }
        Job job = Job.getInstance(conf, "events combiner " + mode);
        job.setJarByClass(Events.class);
        job.setMapperClass(ParseEvents.class);
        if (mode.equals("on")) {
            job.setCombinerClass(SumEvents.class);
        }
        job.setReducerClass(SumEvents.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);
        return job.waitForCompletion(true);
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        if (args.length == 2 && args[0].equals("seed")) {
            seed(conf, new Path(args[1]));
        } else if (args.length == 4 && args[0].equals("aggregate")) {
            System.exit(aggregate(conf, args[1], new Path(args[2]), new Path(args[3])) ? 0 : 1);
        } else {
            throw new IllegalArgumentException("Usage: seed <input> | aggregate on|off <input> <output>");
        }
    }
}

