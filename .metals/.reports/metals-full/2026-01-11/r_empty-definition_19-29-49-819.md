error id: file:///C:/projet_KNN/src/NBMapper.java:java/lang/String#split(+3).
file:///C:/projet_KNN/src/NBMapper.java
empty definition using pc, found symbol in pc: java/lang/String#split(+3).
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 683
uri: file:///C:/projet_KNN/src/NBMapper.java
text:
```scala
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;

public class NBMapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {
    // Profil de l'étudiant à tester (issu de vos données normalisées)
    private double[] pointATester = {0.28, 0.34, 0.05, 0.0, 0.0, 0.37, 0.48, 0.76};

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();
        // Ignorer l'en-tête ou les lignes vides
        if (line.isEmpty() || line.contains("Previous") || key.get() == 0) return;

        String[] cols = line.@@split(",");
        if (cols.length >= 9) {
            try {
                // Lecture des 8 caractéristiques numériques
                double sum = 0;
                for (int i = 0; i < 8; i++) {
                    double valTrain = Double.parseDouble(cols[i].replace("\"", "").trim());
                    sum += Math.pow(valTrain - pointATester[i], 2);
                }
                double distance = Math.sqrt(sum);

                // La cible (Target) est la 9ème colonne (index 8)
                String label = cols[8].replace("\"", "").trim();
                
                context.write(new Text(label), new DoubleWritable(distance));
            } catch (Exception e) {
                // Ignore les erreurs de formatage sur une ligne
            }
        }
    }
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: java/lang/String#split(+3).