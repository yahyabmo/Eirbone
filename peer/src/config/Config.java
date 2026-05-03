package config;

import logger.Logger;

import java.io.*;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
//import java.nio.file.*;

public class Config {

    private static Config instance;
    private final Properties props = new Properties();

    private Config() {}

    public static Config get() {
        if (instance == null) instance = new Config();
        return instance;
    }

    public void load(String path) throws IOException {
        File f = new File(path);
        if (!f.exists()) { Logger.log("[Config] Pas de config.ini, valeurs par défaut."); return; }
        try (InputStream in = new FileInputStream(f)) { props.load(in); }
    }

    public String getTrackerAddress() { return props.getProperty("tracker-address", "127.0.0.1"); }
    public int    getTrackerPort()    { return parseInt("tracker-port", 1234); }
    public int    getListenPort()     { return parseInt("listen-port",  2222);  }
    public int    getUpdateInterval() { return parseInt("update-interval",  5);  }
    public int    getThreadPoolSize() { return parseInt("thread-pool-size", 10);}
    public Path   getSharedDirPath()  { return Paths.get(props.getProperty("shared-dir", "shared"));}
    public Path   getDownloadsDirPath() { return Paths.get(props.getProperty("downloads-dir", "downloads"));}
    public String getLogLevel()    { return props.getProperty("log-level", "INFO"); }
public String getLogFilePath() { return props.getProperty("log-file", "logs/peer.log"); }

    private int parseInt(String key, int def) {
        try { return Integer.parseInt(props.getProperty(key, String.valueOf(def)).trim()); }
        catch (NumberFormatException e) { return def; }
    }
}