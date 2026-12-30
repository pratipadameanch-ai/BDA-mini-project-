import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
 
public class FrequentItemsetDriver {
    public static void main(String[] args) throws Exception {
 
        if (args.length != 2) {
            System.err.println(
                "Usage: FrequentItemsetDriver <input> <output>");
            System.exit(2);
        }
 
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Frequent Itemset Mining");
 
        job.setJarByClass(FrequentItemsetDriver.class);
        job.setMapperClass(ItemsetMapper.class);
        job.setReducerClass(ItemsetReducer.class);
 
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
 
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
 
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
Implementation note: The number of subsets grows exponentially with the number of items in a transaction. This direct subset enumeration is suitable for a small demonstration. For large datasets, use staged Apriori candidate generation and pruning to reduce intermediate records.