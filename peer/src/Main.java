import config.Config;
import files.FileInfo;
import tracker.TrackerClient;
import peer.PeerManager;
import logger.Logger;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.security.NoSuchAlgorithmException;

public class Main {

    public static void main(String[] args) throws Exception {


        String configPath = args.length > 0 ? args[0] : "config.ini";
        Config.get().load(configPath);
        String TrackerAddress= Config.get().getTrackerAddress();
        int TrackerPort= Config.get().getTrackerPort();

        TrackerClient tracker = new TrackerClient(TrackerAddress,TrackerPort);
        

        tracker.connect();

        // Fichiers seed — à remplacer plus tard par une lecture du dossier partagé
        List<FileInfo> seedFiles   = new ArrayList<>();
        List<String>   leechHashes = new ArrayList<>();

        //seedFiles.add(new FileInfo("file_a.dat", 2097152, 1024, "8905e92afeb80fc7722ec89eb0bf0966"));
        tracker.announce(TrackerPort, seedFiles, leechHashes, true);

        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(() -> {
            try {
                tracker.announce(TrackerPort, seedFiles, leechHashes, false);    // update tracker
            } catch (IOException e) {
                if (!e.getMessage().equals("ok")) System.err.println("[Scheduler] Erreur update tracker : " + e.getMessage());
            }
        }, 0, Config.get().getUpdateInterval(), TimeUnit.SECONDS);
        Logger.log("Tapez 'quit' pour quitter.");
        PeerManager peers = new PeerManager(Config.get().getListenPort(), Config.get().getThreadPoolSize());
        peers.start();
        BufferedReader br = new BufferedReader(new InputStreamReader(System.in));
        String line;
        while ((line = br.readLine()) != null) {
            line = line.trim();
            Logger.log("DEBUG: [" + line + "]");
            if (line.startsWith("connect")) {
                String[] parts = line.split(" ");
                peers.connectToPeer(parts[1], Integer.parseInt(parts[2]));
            }
            if (line.startsWith("announce") || line.startsWith("update") || line.startsWith("look")) {
                tracker.send(line);
            }
            if (line.equals("quit")) break;
        }
        scheduler.shutdown();
        tracker.close();
        peers.stop();
    }
}
