package handler;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.io.IOException;
import java.nio.file.Path;

import files.*;
import tracker.TrackerClient;
import peer.PeerManager;
import logger.Logger;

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
        final long  ASSUMED_SPEED_BPS = 50 * 1024; // 50 KB/s
        final float SAFETY_FACTOR     = 3.0f;

        long totalBytes      = fi.getLength();
        long baseTimeout     = (long)((totalBytes / (float) ASSUMED_SPEED_BPS) * 1000 * SAFETY_FACTOR);
        long effectiveTimeout = Math.max(MIN_TIMEOUT_MS, Math.min(baseTimeout, MAX_TIMEOUT_MS));

        Logger.log("[Supervision] Timeout idle fixé à " + effectiveTimeout/1000 + "s"
            + " pour " + fi.getFilename() + " (" + totalBytes/1024 + " KB)");

        long lastProgressTime = System.currentTimeMillis();
        int  lastOwnedCount   = fileManager.getFile(hash).getOwnedPieceCount();

        while (!fileManager.getFile(hash).isComplete()) {

            List<String> trackerPeers = Collections.emptyList();
            try { trackerPeers = tracker.getFile(hash); }
            catch (Exception e) { Logger.log("[Supervision] Erreur tracker : " + e.getMessage()); }

            peers.connectToMultiplePeers(trackerPeers);

            for (String addr : trackerPeers) {
                if (!peers.isConnected(addr)) continue;
                peers.sendInterested(hash, addr);
            }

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
                    Logger.log("[Supervision] Timeout atteint, abandon du téléchargement");
                    break;
                }
                else {
                    try{ tracker.getFile(hash); }
                    catch(Exception e){ Logger.log("[Supervision] Erreur tracker : " + e.getMessage()); }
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
            for (String addr : peerAddrs) {
                String[] ap = addr.split(":");
                if (ap.length == 2 && Integer.parseInt(ap[1])!=peers.listenPort) {
                    peers.connectToPeer(ap[0], Integer.parseInt(ap[1]));
                    Logger.log("[CommandHandler] Connexion à " + addr);
                }
            }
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

    public void handleConnect(String line) throws Exception {
        String[] parts = line.split(" ");
        if (parts.length >= 3) {
            peers.connectToPeer(parts[1], Integer.parseInt(parts[2]));
        } else {
            Logger.log("[Main] Usage: connect <ip> <port>");
        }
    }
    public void handleUpdate(String line) throws Exception {
        List<FileInfo> currentSeeds = fileManager.getSeedFiles();
        List<String> currentLeeches = fileManager.getLeechKeys();
        tracker.announce(Config.get().getListenPort(),currentSeeds, currentLeeches);
    }
}