import config.Config;
import files.DownloadManager;
import files.FileInfo;
import tracker.TrackerClient;
import peer.PeerManager;
import handler.CommandHandler;
import logger.Logger;
import gui.PeerGUI;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.swing.SwingUtilities;

import java.nio.file.Path;

import files.FileManager;

public class Main {

    public static void main(String[] args) throws Exception {

        String configPath = args.length > 0 ? args[0] : "config.ini";
        Config.get().load(configPath);
        String logLevel = Config.get().getLogLevel(); // ex: "DEBUG" ou "INFO"
        if ("DEBUG".equalsIgnoreCase(logLevel)) {
            Logger.setLevel(Logger.Level.DEBUG);
        } else {
            Logger.setLevel(Logger.Level.INFO);
        }
        Logger.setLogFile(Config.get().getLogFilePath());

        Path sharedDir = Config.get().getSharedDirPath();
        Path downloadsDir = Config.get().getDownloadsDirPath();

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

        Logger.info("[Main]Tapez 'quit' pour quitter.");
        PeerManager peers = new PeerManager(Config.get().getListenPort(), Config.get().getThreadPoolSize(), downloadManager);
        peers.start();
        CommandHandler handler = new CommandHandler(tracker, peers, fileManager, downloadManager, downloadsDir);

        scheduler.scheduleAtFixedRate(() -> {
            try {
                List<FileInfo> currentSeeds = fileManager.getSeedFiles();
                List<String> currentLeeches = fileManager.getLeechKeys();
                tracker.update(currentSeeds, currentLeeches);
            } catch (IOException e) {
                Logger.error("[Scheduler] Erreur update tracker : " + e.getMessage());
            }
            peers.broadcastHave();
        }, 0, Config.get().getUpdateInterval(), TimeUnit.SECONDS);

        BufferedReader br = new BufferedReader(new InputStreamReader(System.in));
        String line;

        SwingUtilities.invokeLater(() -> {
            PeerGUI gui = PeerGUI.launch(
                tracker,
                peers,
                fileManager,
                downloadManager,
                handler
            );
        });

        while ((line = br.readLine()) != null) {
            line = line.trim();
            String cmd = line.split(" ")[0];
            if (cmd.equals("download")) {
                handler.handleDownload(line);
            } else if (cmd.equals("look")) {
                handler.handleLook(line);
            } else if (cmd.equals("getfile")) {
                handler.handleGetFile(line);
            } else if (cmd.equals("interested")) {
                handler.handleinterested(line);
            } else if (cmd.equals("getpieces")) {
                handler.handlegetpieces(line);
            }else if (cmd.equals("update")){
                handler.handleUpdate(line);
            } else if (cmd.equals("quit")) {
                scheduler.shutdown();
                tracker.close();
                peers.stop();
                Logger.close();
                System.exit(0);
            } else {
                Logger.warn("[Main] Commande inconnue : " + cmd);
            }
        }
        scheduler.shutdown();
        tracker.close();
        peers.stop();
        Logger.close();
    }
}
