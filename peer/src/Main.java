import config.Config;
import files.DownloadManager;
import files.FileInfo;
import tracker.TrackerClient;
import peer.PeerManager;
import logger.Logger;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import java.nio.file.Path;
import java.nio.file.Paths;

import files.FileManager;

public class Main {

    // Classe interne pour mémoriser le résultat d'un look
    private static class LookResult {
        String filename;
        long length;
        String key;
    }

    public static void main(String[] args) throws Exception {

        String configPath = args.length > 0 ? args[0] : "config.ini";
        Config.get().load(configPath);

        Path sharedDir = Paths.get("shared");
        Path downloadsDir = Paths.get("downloads");

        FileManager fileManager = new FileManager(sharedDir, downloadsDir);
        fileManager.scanAll();
        DownloadManager downloadManager = new DownloadManager(fileManager);

        String trackerAddress = Config.get().getTrackerAddress();
        int trackerPort = Config.get().getTrackerPort();

        TrackerClient tracker = new TrackerClient(trackerAddress, trackerPort);
        tracker.connect();

        List<FileInfo> seedFiles = fileManager.getSeedFiles();
        List<String> leechHashes = fileManager.getLeechKeys();

        tracker.announce(Config.get().getListenPort(), seedFiles, leechHashes);

        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(() -> {
            try {
                List<FileInfo> currentSeeds = fileManager.getSeedFiles();
                List<String> currentLeeches = fileManager.getLeechKeys();
                tracker.update(currentSeeds, currentLeeches);
            } catch (IOException e) {
                Logger.log("[Scheduler] Erreur update tracker : " + e.getMessage());
            }
        }, 0, Config.get().getUpdateInterval(), TimeUnit.SECONDS);

        Logger.log("Tapez 'quit' pour quitter.");
        PeerManager peers = new PeerManager(Config.get().getListenPort(), Config.get().getThreadPoolSize(), downloadManager);
        peers.start();

        BufferedReader br = new BufferedReader(new InputStreamReader(System.in));
        String line;
        LookResult lastLook = null;

        while ((line = br.readLine()) != null) {
            line = line.trim();
            if (line.startsWith("connect")) {
                String[] parts = line.split(" ");
                if (parts.length >= 3) {
                    peers.connectToPeer(parts[1], Integer.parseInt(parts[2]));
                } else {
                    Logger.log("[Main] Usage: connect <ip> <port>");
                }
            } else if (line.startsWith("announce") || line.startsWith("update")) {
                tracker.send(line);
            } else if (line.startsWith("look")) {
                try {
                    String criteria = line.substring(4).trim();
                    if (criteria.startsWith("[") && criteria.endsWith("]")) {
                        criteria = criteria.substring(1, criteria.length() - 1);
                    }
                    // Enlever d'éventuels caractères parasites (ex: $)
                    criteria = criteria.replaceAll("\\$", "");
                    String response = tracker.look(criteria);
                    System.out.println(response);
                    // Parser la réponse
                    int start = response.indexOf('[');
                    int end = response.lastIndexOf(']');
                    if (start != -1 && end != -1) {
                        String content = response.substring(start + 1, end).trim();
                        String[] tokens = content.split(" ");
                        if (tokens.length >= 4) {
                            lastLook = new LookResult();
                            lastLook.filename = tokens[0];
                            lastLook.length = Long.parseLong(tokens[1]);
                            lastLook.key = tokens[3];
                            Logger.log("[Main] Mémorisé : " + lastLook.filename +
                                    " (" + lastLook.length + " octets) clé=" + lastLook.key);
                        }
                    }
                } catch (IOException e) {
                    Logger.log("[Main] Erreur look : " + e.getMessage());
                }
            } else if (line.startsWith("getfile")) {
                String[] parts = line.split(" ");
                if (parts.length < 2) {
                    Logger.log("[Main] Usage: getfile <key>");
                    continue;
                }
                String key = parts[1];
                try {
                    String response = tracker.getfile(key);
                    System.out.println(response);
                    if (lastLook != null && lastLook.key.equals(key)) {
                        fileManager.createDownload(key, lastLook.filename, lastLook.length);
                        Logger.log("[Main] Téléchargement créé pour " + key);
                    } else {
                        Logger.log("[Main] Aucune info mémorisée pour cette clé. Faites un look d'abord.");
                    }
                    // Connexion automatique au premier pair
                    int pStart = response.indexOf('[');
                    int pEnd = response.lastIndexOf(']');
                    if (pStart != -1 && pEnd != -1) {
                        String peersList = response.substring(pStart + 1, pEnd).trim();
                        if (!peersList.isEmpty()) {
                            String[] addr = peersList.split(":");
                            if (addr.length == 2) {
                                String ip = addr[0];
                                int port = Integer.parseInt(addr[1]);
                                peers.connectToPeer(ip, port);
                                Logger.log("[Main] Connexion automatique à " + ip + ":" + port);
                            }
                        }
                    }
                } catch (IOException e) {
                    Logger.log("[Main] Erreur getfile : " + e.getMessage());
                }
            } else if (line.equals("quit")) {
                break;
            } else {
                peers.sendToAll(line);
            }
        }
        scheduler.shutdown();
        tracker.close();
        peers.stop();
    }
}