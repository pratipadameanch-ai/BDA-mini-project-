import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
 
public class ItemsetReducer
    extends Reducer<Text, IntWritable, Text, IntWritable> {
 
    private static final int MIN_SUPPORT = 3;
 
    @Override
    public void reduce(Text key, Iterable<IntWritable> values,
                       Context context)
            throws IOException, InterruptedException {
 
        int count = 0;
        for (IntWritable value : values) {
            count += value.get();
        }
 
        if (count >= MIN_SUPPORT) {
            context.write(key, new IntWritable(count));
        }
    }
}