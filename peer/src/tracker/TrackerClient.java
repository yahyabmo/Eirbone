package tracker;

import files.FileInfo;
import logger.Logger;

import java.io.*;
import java.net.Socket;
import java.util.List;
import java.security.NoSuchAlgorithmException;

public class TrackerClient {

    private Socket         socket;
    private BufferedReader reader;
    private PrintWriter    writer;
    

    private final String host;
    private final int    port;

    public TrackerClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void connect() throws IOException {
        socket = new Socket(host, port);
        reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        writer = new PrintWriter(new OutputStreamWriter(socket.getOutputStream()), true);
        Logger.log("[Tracker] Connecté à " + host + ":" + port);
    }

    public void announce(int listenPort,
                         List<FileInfo> seedFiles,
                         List<String>   leechHashes, boolean isFirst) throws IOException {

        StringBuilder sb = new StringBuilder();
        if (isFirst) sb.append("announce listen ").append(listenPort);
        else sb.append("update listen ").append(listenPort);

        sb.append(" seed [");
        for (int i = 0; i < seedFiles.size(); i++) {
            if (i > 0) sb.append(" ");
            sb.append(seedFiles.get(i).toToken());
        }
        sb.append("]");

        sb.append(" leech [");
        for (int i = 0; i < leechHashes.size(); i++) {
            if (i > 0) sb.append(" ");
            sb.append(leechHashes.get(i));
        }
        sb.append("]");

        send(sb.toString());

        String response = readLine();
        if (!"ok".equals(response.trim()))
            throw new IOException("Announce refusé : " + response);

        Logger.log("[Tracker] Announce accepté.");
    }

    public String look(String criteria) throws IOException {
    // Construire le message avec les critères entre crochets
    String msg = "look [" + criteria + "]";
    send(msg);
    
    // Lire la réponse du tracker
    String response = readLine();
    if (!response.startsWith("list")) {
        throw new IOException("Réponse inattendue : " + response);
    }
    return response;
}

    public void close() {
        try { if (socket != null) socket.close(); } catch (IOException ignored) {}
    }

    public void send(String msg) {
        Logger.log("[Tracker] → " + msg);
        writer.println(msg);
    }

    private String readLine() throws IOException {
        String line = reader.readLine();
        Logger.log("[Tracker] ← " + line);
        return line;
    }
}
