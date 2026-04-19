error id: file:///C:/projet_KNN/src/NBDriver.java:_empty_/Text#
file:///C:/projet_KNN/src/NBDriver.java
empty definition using pc, found symbol in pc: _empty_/Text#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 888
uri: file:///C:/projet_KNN/src/NBDriver.java
text:
```scala
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class NBDriver {
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: NBDriver <input> <output>");
            System.exit(-1);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "KNN Prediction Etudiant");
        
        job.setJarByClass(NBDriver.class);
        job.setMapperClass(NBMapper.class);
        job.setReducerClass(NBReducer.class);

        // Sorties Mapper : Text (Label) et DoubleWritable (Distance)
        job.setMapOutputKeyClass(@@Text.class);
        job.setMapOutputValueClass(DoubleWritable.class);

        // Sorties Finales : Text et Text
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: _empty_/Text#