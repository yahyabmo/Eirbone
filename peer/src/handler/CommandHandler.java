package handler;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.io.IOException;
import java.nio.file.Path;

import files.*;
import tracker.TrackerClient;
import peer.PeerManager;
import logger.Logger;
import config.Config;

public class CommandHandler {
    private TrackerClient  tracker;
    private PeerManager    peers;
    private FileManager    fileManager;
    private DownloadManager downloadManager;
    private Path downloadsDir;
    private final ExecutorService downloadPool = Executors.newCachedThreadPool();

    public CommandHandler(TrackerClient tracker, PeerManager peer, FileManager fileManager, DownloadManager downloadManager, Path downloadsDir){
        this.tracker=tracker;
        this.peers=peer;
        this.fileManager=fileManager;
        this.downloadManager=downloadManager;
        this.downloadsDir=downloadsDir;
    }

    public void handleDownload(String line) throws Exception {
        String filename = line.substring(8).trim();
        List<FileInfo> results = tracker.look("filename=" + filename, downloadsDir);
        if (results.isEmpty()) { Logger.log("Fichier introuvable : " + filename); return; }

        FileInfo found = results.get(0);
        String hash = found.getKey();

        fileManager.createDownload(hash, found.getFilename(), found.getLength());
        downloadManager.startDownload(hash);

        Logger.log("[Download] Téléchargement de '" + filename + "' lancé en arrière-plan.");

        downloadPool.submit(() -> supervisionLoop(hash, found));
    }
    

    private void supervisionLoop(String hash, FileInfo fi) {
        final int   POLL_INTERVAL_MS  = 5000;
        final long  MIN_TIMEOUT_MS    = 30_000;
        final long  MAX_TIMEOUT_MS    = 300_000;
        final long  ASSUMED_SPEED_BPS = 50 * 1024;
        final float SAFETY_FACTOR     = 3.0f;

        long totalBytes       = fi.getLength();
        long baseTimeout      = (long)((totalBytes / (float) ASSUMED_SPEED_BPS) * 1000 * SAFETY_FACTOR);
        long effectiveTimeout = Math.max(MIN_TIMEOUT_MS, Math.min(baseTimeout, MAX_TIMEOUT_MS));

        long lastProgressTime = System.currentTimeMillis();
        int  lastOwnedCount   = fileManager.getFile(hash).getOwnedPieceCount();
        Set<String> exhaustedPeers = new HashSet<>();

        while (!fileManager.getFile(hash).isComplete()) {

            Set<String> activeHashes = downloadManager.getActiveHashes();
            Set<String> newlyEvicted = peers.disconnectExhaustedPeers(hash, activeHashes);
            exhaustedPeers.addAll(newlyEvicted);
            if (!newlyEvicted.isEmpty())
                Logger.log("[Supervision] " + newlyEvicted.size() + " peer(s) évincé(s) : " + newlyEvicted);

            List<String> trackerPeers = Collections.emptyList();
            try { trackerPeers = tracker.getFile(hash); }
            catch (Exception e) { Logger.log("[Supervision] Erreur tracker : " + e.getMessage()); }


            // ★★★ AJOUT : se connecter aux pairs avant d'envoyer interested ★★★
            for (String addr : trackerPeers) {
                String[] ap = addr.split(":");
                if (ap.length == 2) {
                    int peerPort = Integer.parseInt(ap[1]);
                    // Ne pas se connecter à soi-même
                    if (peerPort != peers.listenPort && !peers.isConnected(addr)) {
                        try {
                            peers.connectToPeer(ap[0], peerPort);
                            Logger.log("[Supervision] Connexion vers " + addr);
                        } catch (IOException e) {
                            Logger.log("[Supervision] Échec connexion " + addr + " : " + e.getMessage());
                        }
                    }
                }
            }

            // Maintenant on peut envoyer interested à tous les pairs connectés
            for (String addr : trackerPeers) {
                if (!peers.isConnected(addr)) continue; // peut échouer si connexion pas encore terminée
                peers.sendInterested(hash, addr);
                Logger.log("[Supervision] Envoi interested à " + addr);
            }


            // 5. Progression
            // --- reste de la boucle inchangé ---
            int  owned    = fileManager.getFile(hash).getOwnedPieceCount();
            int  reserved = downloadManager.getReservedPieces(hash).size();
            int  total    = fi.getTotalPieces();
            long now      = System.currentTimeMillis();
            long idleMs   = now - lastProgressTime;

            if (owned > lastOwnedCount) {
                lastProgressTime = now;
                lastOwnedCount   = owned;
                Logger.log("[Supervision] Progression : " + owned + "/" + total
                    + " pièces (" + (owned * 100 / total) + "%)");
            } else if (reserved > 0) {
                lastProgressTime = now;
                Logger.log("[Supervision] Transit actif : " + reserved
                    + " pièces en vol, " + owned + "/" + total);
            } else {
                Logger.log("[Supervision] Idle depuis " + idleMs/1000 + "s"
                    + " / timeout=" + effectiveTimeout/1000 + "s"
                    + " owned=" + owned + "/" + total);
                if (idleMs >= effectiveTimeout) {
                    Logger.log("[Supervision] Timeout atteint, abandon");
                    break;
                }
            }

            try { Thread.sleep(POLL_INTERVAL_MS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
        }

        if (fileManager.getFile(hash).isComplete()) {
            Logger.log("[Supervision] Terminé : " + fi.getFilename());
            downloadManager.checkCompletion(hash);
        }
    }





    public void handleLook(String line) throws Exception {
        try {
            String criteria = line.substring(4).trim();
            List<FileInfo> results = tracker.look(criteria, downloadsDir);
            for (FileInfo found : results) {
                fileManager.createDownload(found.getKey(), found.getFilename(), found.getLength());
                downloadManager.startDownload(found.getKey());
                Logger.log("[CommandHendler] " + found.getFilename() + " clé=" + found.getKey());
            }
        } catch (IOException e) {
            Logger.log("[CommandHandler] Erreur look : " + e.getMessage());
        }
    }

    public void handleGetFile(String line) throws Exception {
        String[] parts = line.split(" ");
        if (parts.length < 2) { Logger.log("[CommandHandler] Usage: getfile <hash>"); return; }
        String key = parts[1];
        try {
            files.FileInfo fi = fileManager.getFile(key);
            if (fi == null) {
                Logger.log("[CommandHandler] Clé inconnue — faites un look d'abord.");
                return;
            }

            List<String> peerAddrs = tracker.getFile(key);
            peers.connectToMultiplePeers(peerAddrs);
        } catch (Exception e) {
            Logger.log("[CommandHandler] Erreur getfile : " + e.getMessage());
        }
    }

    public void handleinterested(String line){
        String[] parts = line.split(" ");
        if (parts.length < 2) { Logger.log("[CommandHandler] Usage: interested <hash>"); return; }
        peers.sendToAll(line);
    }

    public void handlegetpieces(String line){
        String[] parts = line.split(" ");
        if (parts.length < 4) { Logger.log("[CommandHandler] Usage: interested <hash>"); return; }
        peers.sendToAll(line);
    }


    public void handleUpdate(String line) throws Exception {
        List<FileInfo> currentSeeds = fileManager.getSeedFiles();
        List<String> currentLeeches = fileManager.getLeechKeys();
        tracker.announce(1234,currentSeeds, currentLeeches);
    }
}
