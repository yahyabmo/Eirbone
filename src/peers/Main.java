public class Main {
    public static void main(String[] args) throws Exception {
        // 1. Charger la config
        Config c = new Config("config.ini");
        
        // 2. Créer le Peer
        Peer p = new Peer(c.peerPort);
        p.seedFiles.add(new FileInfo("file_a.dat", 2097152, "8905e92afeb80fc7722ec89eb0bf0966"));

        // 3. Communiquer avec le Tracker
        TrackerCommunicator tc = new TrackerCommunicator(c.trackerAddress, c.trackerPort);
        tc.announce(p);
        
        System.out.println("Peer lancé sur le port " + p.listeningPort);
    }
}
