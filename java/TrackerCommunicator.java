import java.io.*;
import java.net.Socket;

public class TrackerCommunicator {
    public String host;
    public int port;

    public TrackerCommunicator(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void announce(Peer peer) throws Exception {
        String msg = "announce listen " + peer.listeningPort + " seed [";
        for (FileInfo f : peer.seedFiles) 
            msg += f.fileName + " " + f.length + " " + f.pieceSize + " " + f.key + " ";
        
        msg = msg.trim() + "] leech [";
        for (FileInfo f : peer.leechFiles) msg += f.key + " ";
        msg = msg.trim() + "]\n"; // Fin de msg

        System.out.print("< " + msg);  

        try (Socket s = new Socket(host, port);
             PrintWriter out = new PrintWriter(s.getOutputStream(), true);
             BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()))) {
            
            out.print(msg);
            out.flush();
            String res = in.readLine();
            System.out.println("> " + (res != null ? res : "Pas de réponse"));
        }
    }
}
