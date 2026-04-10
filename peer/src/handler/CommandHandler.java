package handler;

import java.util.List;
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
        if (results.isEmpty()) { Logger.log("Fichier introuvable."); return; }

        FileInfo found = results.get(0);
        String hash = found.getKey();

        fileManager.createDownload(hash, found.getFilename(), found.getLength());
        downloadManager.startDownload(hash);

        List<String> peerAddrs = tracker.getFile(hash);
        if (peerAddrs.isEmpty()) { Logger.log("Aucun peer disponible."); return; }

        for (String addr : peerAddrs) {
            String[] ap = addr.split(":");
            if (Integer.parseInt(ap[1])!=peers.listenPort) peers.connectToPeer(ap[0], Integer.parseInt(ap[1]));
        }
        Thread.sleep(200);
        for (String addr : peerAddrs) {
            peers.sendInterested(hash, addr);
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
}