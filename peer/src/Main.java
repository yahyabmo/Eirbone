import config.Config;
import files.FileInfo;
import tracker.TrackerClient;

import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;

public class Main {

    public static void main(String[] args) throws Exception {

        Config.get().load("config.ini");

        TrackerClient tracker = new TrackerClient(
                Config.get().getTrackerAddress(),
                Config.get().getTrackerPort());

        tracker.connect();

        // Fichiers seed — à remplacer plus tard par une lecture du dossier partagé
        List<FileInfo> seedFiles   = new ArrayList<>();
        List<String>   leechHashes = new ArrayList<>();

        seedFiles.add(new FileInfo("file_a.dat", 2097152, 1024, "8905e92afeb80fc7722ec89eb0bf0966"));

        tracker.announce(Config.get().getListenPort(), seedFiles, leechHashes);

        System.out.println("Tapez 'quit' pour quitter.");
        Scanner sc = new Scanner(System.in);
        while (sc.hasNextLine()) {
            if ("quit".equals(sc.nextLine().trim())) break;
        }

        tracker.close();
    }
}