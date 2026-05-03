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
        if (results.isEmpty()) { Logger.warn("Fichier introuvable : " + filename); return; }

        FileInfo found = results.get(0);
        String hash = found.getKey();

        fileManager.createDownload(hash, found.getFilename(), found.getLength());
        downloadManager.startDownload(hash);

        Logger.info("[Download] Téléchargement de '" + filename + "' lancé en arrière-plan.");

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
        int round = 0;
        List<String> trackerPeers = Collections.emptyList();
        while (!fileManager.getFile(hash).isComplete()) {
            if (round % 10 == 0) {
                Set<String> activeHashes = downloadManager.getActiveHashes();
                Set<String> newlyEvicted = peers.disconnectExhaustedPeers(hash, activeHashes);
                exhaustedPeers.addAll(newlyEvicted);
                if (!newlyEvicted.isEmpty())
                    Logger.info("[Supervision] " + newlyEvicted.size() + " peer(s) évincé(s) : " + newlyEvicted);

                try { trackerPeers = tracker.getFile(hash); }
                catch (Exception e) { Logger.warn("[Supervision] Erreur tracker : " + e.getMessage()); }
            }
            if (round % 50 == 0 && !exhaustedPeers.isEmpty()) {
                Logger.debug("[Supervision] Réinitialisation exhaustedPeers pour " + hash);
                exhaustedPeers.clear();
            }
            round++;

            List<String> candidates = trackerPeers.stream().filter(addr -> !exhaustedPeers.contains(addr)).collect(Collectors.toList());
 
            peers.connectToMultiplePeers(candidates);

            // Maintenant on peut envoyer interested à tous les pairs connectés
            for (String addr : candidates) {
                if (!peers.isConnected(addr)) continue; // peut échouer si connexion pas encore terminée
                peers.sendInterested(hash, addr);
                Logger.debug("[Supervision] Envoi interested à " + addr);
            }


            // 5. Progression
            int  owned    = fileManager.getFile(hash).getOwnedPieceCount();
            int  reserved = downloadManager.getReservedPieces(hash).size();
            int  total    = fi.getTotalPieces();
            long now      = System.currentTimeMillis();
            long idleMs   = now - lastProgressTime;

            if (owned > lastOwnedCount) {
                lastProgressTime = now;
                lastOwnedCount   = owned;
                Logger.info("[Supervision] Progression : " + owned + "/" + total
                    + " pièces (" + (owned * 100 / total) + "%)");
            } else if (reserved > 0) {
                lastProgressTime = now;
                Logger.info("[Supervision] Transit actif : " + reserved
                    + " pièces en vol, " + owned + "/" + total);
            } else {
                Logger.info("[Supervision] Idle depuis " + idleMs/1000 + "s"
                    + " / timeout=" + effectiveTimeout/1000 + "s"
                    + " owned=" + owned + "/" + total);
                if (idleMs >= effectiveTimeout) {
                    Logger.warn("[Supervision] Timeout atteint, abandon");
                    break;
                }
            }

            try { Thread.sleep(POLL_INTERVAL_MS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
        }

        if (fileManager.getFile(hash).isComplete()) {
            Logger.info("[Supervision] Terminé : " + fi.getFilename());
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
                Logger.info("[CommandHendler] " + found.getFilename() + " clé=" + found.getKey());
            }
        } catch (IOException e) {
            Logger.error("[CommandHandler] Erreur look : " + e.getMessage());
        }
    }

    public void handleGetFile(String line) throws Exception {
        String[] parts = line.split(" ");
        if (parts.length < 2) { Logger.warn("[CommandHandler] Usage: getfile <hash>"); return; }
        String key = parts[1];
        try {
            files.FileInfo fi = fileManager.getFile(key);
            if (fi == null) {
                Logger.warn("[CommandHandler] Clé inconnue — faites un look d'abord.");
                return;
            }

            List<String> peerAddrs = tracker.getFile(key);
            peers.connectToMultiplePeers(peerAddrs);
        } catch (Exception e) {
            Logger.error("[CommandHandler] Erreur getfile : " + e.getMessage());
        }
    }

    public void handleinterested(String line){
        String[] parts = line.split(" ");
        if (parts.length < 2) { Logger.warn("[CommandHandler] Usage: interested <hash>"); return; }
        peers.sendToAll(line);
    }

    public void handlegetpieces(String line){
        String[] parts = line.split(" ");
        if (parts.length < 4) { Logger.warn("[CommandHandler] Usage: interested <hash>"); return; }
        peers.sendToAll(line);
    }


    public void handleUpdate(String line) throws Exception {
        List<FileInfo> currentSeeds = fileManager.getSeedFiles();
        List<String> currentLeeches = fileManager.getLeechKeys();
        tracker.update(currentSeeds, currentLeeches);
    }
}
