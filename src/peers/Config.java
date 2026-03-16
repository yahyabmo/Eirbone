import java.io.*;
import java.util.Properties;

public class Config {
    public String trackerAddress = "127.0.0.1";
    public int trackerPort = 12345, peerPort = 2222;

    public Config(String path) {
        try (FileInputStream fis = new FileInputStream(path)) {
            Properties p = new Properties();
            p.load(fis);
            trackerAddress = p.getProperty("tracker-address", trackerAddress);
            trackerPort = Integer.parseInt(p.getProperty("tracker-port", "12345"));
            peerPort = Integer.parseInt(p.getProperty("peer-port", "2222"));
        } catch (Exception e) {
            System.out.println("Note: Fichier config non chargé, utilisation des défauts.");
        }
    }
}
