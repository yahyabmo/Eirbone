package tracker;

import files.FileInfo;
import logger.Logger;

import java.io.*;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.nio.file.Path;

public class TrackerClient {

    private Socket socket;
    private BufferedReader reader;
    private PrintWriter writer;

    private final String host;
    private final int port;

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

    public synchronized void announce(int listenPort,
                         List<FileInfo> seedFiles,
                         List<String> leechHashes) throws IOException {
        Logger.info("waiting in announce");

        StringBuilder sb = new StringBuilder();
        sb.append("announce listen ").append(listenPort);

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

    public synchronized void update(List<FileInfo> seedFiles, List<String> leechHashes)
            throws IOException {
                Logger.info("waiting in update");
        StringBuilder sb = new StringBuilder();
        sb.append("update seed [");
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
            throw new IOException("Update refusé : " + response);
        Logger.log("[Tracker] Update accepté.");
    }

    // TrackerClient — retourner des listes parsées directement

public synchronized List<FileInfo> look(String criteria, Path downloadsDir) throws IOException {
    Logger.info("waiting in look");
    send("look [" + criteria + "]");
    String response = readLine();
    if (!response.startsWith("list"))
        throw new IOException("Réponse inattendue : " + response);

    List<FileInfo> results = new ArrayList<>();
    int start = response.indexOf('[');
    int end   = response.lastIndexOf(']');
    if (start == -1 || end == -1) return results;

    String[] tokens = response.substring(start + 1, end).trim().split(" ");
    for (int i = 0; i + 3 < tokens.length; i += 4) {
        results.add(FileInfo.forDownload(tokens[i], tokens[i+3], Long.parseLong(tokens[i+1]), downloadsDir));
    }
    Logger.info("out of look");
    return results;

}

public synchronized List<String> getFile(String key) throws IOException {
    Logger.info("waiting in getfile");
    send("getfile " + key);
    String response = readLine();
    if (!response.startsWith("peers"))
        throw new IOException("Réponse inattendue : " + response);

    List<String> peers = new ArrayList<>();
    int start = response.indexOf('[');
    int end   = response.lastIndexOf(']');
    if (start == -1 || end == -1) return peers;

    String content = response.substring(start + 1, end).trim();
    if (!content.isEmpty())
        peers.addAll(Arrays.asList(content.split("\\s+")));
    Logger.info("out of getfile");
    return peers;
}

    public void close() {
        try {
            if (socket != null) socket.close();
        } catch (IOException ignored) {
        }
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