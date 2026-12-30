import java.io.IOException;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
 
public class ItemsetMapper
    extends Mapper<LongWritable, Text, Text, IntWritable> {
 
    private static final IntWritable ONE = new IntWritable(1);
    private final Text outputKey = new Text();
 
    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
 
        String[] parts = value.toString().split(",");
        Set<String> unique = new LinkedHashSet<>();
 
        for (String part : parts) {
            String item = part.trim();
            if (!item.isEmpty()) unique.add(item);
        }
 
        String[] items = unique.toArray(new String[0]);
        Arrays.sort(items);
 
        // Generate all non-empty subsets of this transaction.
        for (int mask = 1; mask < (1 << items.length); mask++) {
            StringBuilder subset = new StringBuilder();
 
            for (int i = 0; i < items.length; i++) {
                if ((mask & (1 << i)) != 0) {
                    if (subset.length() > 0) subset.append(",");
                    subset.append(items[i]);
                }
            }
 
            outputKey.set(subset.toString());
            context.write(outputKey, ONE);
        }
    }
}