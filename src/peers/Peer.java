import java.util.*;

public class Peer {
    public int listeningPort;
    public List<FileInfo> seedFiles = new ArrayList<>();
    public List<FileInfo> leechFiles = new ArrayList<>();

    public Peer(int port) { 
        this.listeningPort = port; 
    }
}
