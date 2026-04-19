import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;

public class NBMapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {

    // Profil de l'étudiant à tester (Valeurs normalisées)
    // Ordre : Qualification, Admission, Age, Grade1, Grade2, Chômage, Inflation, PIB
    // private double[] pointATester = {0.28, 0.34, 0.05, 0.0, 0.0, 0.37, 0.48, 0.76};
    private double[] pointATester; // On ne l'initialise plus ici

    @Override
    protected void setup(Context context) {
        // Récupérer la chaîne de caractères depuis la configuration
        String pointStr = context.getConfiguration().get("pointATester");
        if (pointStr != null) {
            String[] parts = pointStr.split(",");
            pointATester = new double[parts.length];
            for (int i = 0; i < parts.length; i++) {
                pointATester[i] = Double.parseDouble(parts[i]);
            }
        }
    }

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();
        
        // Ignorer l'en-tête du fichier CSV
        if (line.contains("Previous.qualification") || key.get() == 0) return;

        String[] cols = line.split(",");
        
        try {
            // Extraction des caractéristiques (8 colonnes)
            double[] trainPoint = new double[8];
            for (int i = 0; i < 8; i++) {
                trainPoint[i] = Double.parseDouble(cols[i]);
            }
            // Calcul de la Distance Euclidienne
            double sum = 0;
            for (int i = 0; i < trainPoint.length; i++) {
                sum += Math.pow(trainPoint[i] - pointATester[i], 2);
            }
            double distance = Math.sqrt(sum);

            // La cible (Target) est à l'index 8
            String label = cols[8].replace("\"", "").trim(); 
            
            // On envoie le label et sa distance au Reducer
            context.write(new Text(label), new DoubleWritable(distance));
            
        } catch (Exception e) {
            // Ignorer les lignes mal formées
        }
    }
}