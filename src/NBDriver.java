// Importation des classes de configuration pour gérer les paramètres du cluster
import org.apache.hadoop.conf.Configuration;
// Importation de la classe Path pour manipuler les chemins de fichiers dans HDFS
import org.apache.hadoop.fs.Path;
// Importation des types de données sérialisables propres à Hadoop (Text, DoubleWritable, etc.)
import org.apache.hadoop.io.*;
// Importation de la classe principale pour définir et soumettre un job MapReduce
import org.apache.hadoop.mapreduce.Job;
// Importation des formats d'entrée et de sortie pour les fichiers
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Classe Driver : C'est le point d'entrée du programme.
 * Elle configure le Job, définit les classes Mapper/Reducer et gère les chemins HDFS.
 */
public class NBDriver {
    public static void main(String[] args) throws Exception {
        
        // 1. Vérification des arguments d'entrée (Chemin source et Chemin destination)
        if (args.length != 2) {
            System.err.println("Usage: NBDriver <input path> <output path>");
            // Quitter le programme avec un code d'erreur si les arguments manquent
            System.exit(-1);
        }

        // 2. Initialisation de la configuration Hadoop
        Configuration conf = new Configuration();
        // Option A : Valeurs définies ici (plus facile à changer que dans le Mapper)
        String etudiantCible = "0.28,0.34,0.05,0.0,0.0,0.37,0.48,0.76";
        conf.set("pointATester", etudiantCible);
        
        // Option B : Passer K dynamiquement aussi (comme vu précédemment)
        conf.setInt("k_neighbors", 5);

        // 3. Création d'une instance de Job avec un nom descriptif pour le suivi (Monitoring)
        Job job = Job.getInstance(conf, "KNN Prediction Risque Abandon");
        
        // 4. Définition de la classe Driver pour que Hadoop puisse localiser le fichier JAR
        job.setJarByClass(NBDriver.class);
        
        // 5. Spécification de la classe Mapper et de la classe Reducer à utiliser
        job.setMapperClass(NBMapper.class);
        job.setReducerClass(NBReducer.class);

        // 6. Définition des types de données de sortie pour l'étape MAP (Sortie intermédiaire)
        // La clé sera de type Texte (ex: ID du client ou classe)
        job.setMapOutputKeyClass(Text.class);
        // La valeur sera un nombre réel (ex: la distance calculée pour le KNN)
        job.setMapOutputValueClass(DoubleWritable.class);

        // 7. Définition des types de données de sortie FINALE (après le Reducer)
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // 8. Configuration des chemins de fichiers dans le système HDFS
        // args[0] est le premier paramètre passé en ligne de commande (chemin d'entrée)
        FileInputFormat.addInputPath(job, new Path(args[0]));
        // args[1] est le second paramètre (chemin du dossier de sortie)
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        // 9. Lancement du job et attente de sa fin
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}