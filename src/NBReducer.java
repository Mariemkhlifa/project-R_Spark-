import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;
import java.util.*;

public class NBReducer extends Reducer<Text, DoubleWritable, Text, Text> {

    // TreeMap stocke les distances triées automatiquement (Clé = Distance, Valeur = Label)
    private TreeMap<Double, String> distancesMap = new TreeMap<>();
    private final int K ;

    @Override
    protected void reduce(Text key, Iterable<DoubleWritable> values, Context context) {
        for (DoubleWritable val : values) {
            distancesMap.put(val.get(), key.toString());
            
            // On ne garde que les K plus petits (les plus proches)
            if (distancesMap.size() > K) {
                distancesMap.pollLastEntry();
            }
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        Map<String, Integer> counts = new HashMap<>();
        
        // Compter les occurrences parmi les K voisins
        for (String label : distancesMap.values()) {
            counts.put(label, counts.getOrDefault(label, 0) + 1);
        }

        // Déterminer la classe majoritaire
        String result = "Inconnu";
        int maxVotes = -1;
        for (Map.Entry<String, Integer> entry : counts.entrySet()) {
            if (entry.getValue() > maxVotes) {
                maxVotes = entry.getValue();
                result = entry.getKey();
            }
        }

        // Sortie finale : Résultat et Niveau de confiance
        context.write(new Text("Résultat de la prédiction :"), new Text(result));
        context.write(new Text("Confiance (Votes) :"), new Text(maxVotes + "/" + K));
    }
}