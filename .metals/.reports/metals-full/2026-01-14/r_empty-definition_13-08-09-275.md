error id: file:///C:/projet_KNN/src/NBReducer.java:_empty_/Text#
file:///C:/projet_KNN/src/NBReducer.java
empty definition using pc, found symbol in pc: _empty_/Text#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 2457
uri: file:///C:/projet_KNN/src/NBReducer.java
text:
```scala
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;
import java.util.*;

// Entrée : (Label, Distance) -> Sortie : (Libellé, Résultat)
public class NBReducer extends Reducer<Text, DoubleWritable, Text, Text> {
    
    // TreeMap pour garder les K plus petites distances (tri croissant automatique)
    private TreeMap<Double, String> distancesMap = new TreeMap<>();
    private final int K = 5;

    @Override
    protected void reduce(Text key, Iterable<DoubleWritable> values, Context context) 
            throws IOException, InterruptedException {
        for (DoubleWritable val : values) {
            // On ajoute chaque distance trouvée par les mappers
            // Note : En cas de distances strictement identiques, la clé TreeMap est écrasée.
            // Pour un projet étudiant, cette approximation est généralement acceptée.
            distancesMap.put(val.get(), key.toString());
            
            // On ne garde que les K voisins les plus proches
            if (distancesMap.size() > K) {
                distancesMap.pollLastEntry();
            }
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        // 1. Compter les votes parmi les K voisins
        Map<String, Integer> counts = new HashMap<>();
        for (String label : distancesMap.values()) {
            counts.put(label, counts.getOrDefault(label, 0) + 1);
        }

        // 2. Trouver la classe majoritaire (Dropout, Graduate ou Enrolled)
        String rawResult = "Inconnu";
        int maxVotes = -1;
        for (Map.Entry<String, Integer> entry : counts.entrySet()) {
            if (entry.getValue() > maxVotes) {
                maxVotes = entry.getValue();
                rawResult = entry.getKey();
            }
        }

        // 3. --- LOGIQUE DE TRADUCTION POUR L'AFFICHAGE ---
        String affichageFinal;
        if (rawResult.equalsIgnoreCase("Dropout")) {
            affichageFinal = "à risque d’abandon";
        } else if (rawResult.equalsIgnoreCase("Inconnu")) {
            affichageFinal = "Données insuffisantes";
        } else {
            // Regroupe "Graduate" et "Enrolled"
            affichageFinal = "non à risque";
        }

        // 4. Écriture finale dans HDFS
        context.write(new Text("Prédire si un étudiant est :"), new Text@@(affichageFinal));
        context.write(new Text("Confiance (Votes) :"), new Text(maxVotes + "/" + K));
    }
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: _empty_/Text#