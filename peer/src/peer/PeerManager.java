package peer;

import logger.Logger;
import files.*;

import java.io.*;
import java.net.*;
import java.nio.*;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;


public class PeerManager implements Runnable {

    private Selector            selector;
    private ServerSocketChannel serverChannel;
    private volatile boolean    running = false;

    public final int listenPort;
    private int threadPoolSize;
    private ExecutorService threadPool;
    private final ConcurrentLinkedQueue<Runnable> pendingChanges =new ConcurrentLinkedQueue<>();
    private final Map<SocketChannel, SelectionKey> peers = new ConcurrentHashMap<>();
    private final Map<String, SelectionKey> peersByAddr = new ConcurrentHashMap<>();
    private DownloadManager downloadManager;
    public final int MAX_CONNECTIONS = 7;
    private final AtomicInteger numConnections = new AtomicInteger(0);

    public PeerManager(int listenPort, int threadPoolSize, DownloadManager downloadmanager) {
        this.threadPoolSize= threadPoolSize;
        this.listenPort = listenPort;
        downloadManager=downloadmanager;
    }

    public void start() throws IOException {
        threadPool = Executors.newFixedThreadPool(threadPoolSize);
        selector      = Selector.open();
        serverChannel = ServerSocketChannel.open();

        serverChannel.bind(new InetSocketAddress(listenPort));
        serverChannel.configureBlocking(false);
        serverChannel.register(selector, SelectionKey.OP_ACCEPT);

        running = true;
        Thread t = new Thread(this, "PeerManager");
        t.setDaemon(true);
        t.start();

        Logger.log("[PeerManager] En écoute sur le port " + listenPort);
    }


    @Override
    public void run() {
        while (running) {
            try {
                Runnable change;
                while ((change=pendingChanges.poll())!=null){
                    change.run();
                }
                selector.select();

                Iterator<SelectionKey> keys = selector.selectedKeys().iterator();

                while (keys.hasNext()) {
                    SelectionKey key = keys.next();
                    keys.remove();

                    if (!key.isValid()) continue;
                    if (key.isAcceptable()) {
                        handleAccept();
                    } else if (key.isConnectable()) {
                        handleConnect(key);
                    } else if (key.isReadable()) {
                        handleRead(key);
                    }
                    else if (key.isWritable()) {
                        handleWrite(key);
                    }
                }

            } catch (IOException e) {
                if (running) System.err.println("[PeerManager] Erreur selector : " + e.getMessage());
            }
        }
    }

    public void connectToPeer(String ip, int port) throws IOException {
        if (numConnections.get() >= MAX_CONNECTIONS) {
            Logger.log("[PeerManager] Nombre maximum de connexions atteint, impossible de se connecter à " + ip + ":" + port);
            return;
        }
        if (isConnected(ip + ":" + port) || port == listenPort) {
            Logger.log("[PeerManager] Déjà connecté à " + ip + ":" + port);
            return;
        }

       pendingChanges.add(() -> {
            try {
                SocketChannel channel = SocketChannel.open();
                channel.configureBlocking(false);
                channel.register(selector, SelectionKey.OP_CONNECT);
                channel.connect(new InetSocketAddress(ip, port));
                Logger.log("[PeerManager] Connexion vers " + ip + ":" + port + " initiée...");
            } catch (IOException e) {
                Logger.log("[PeerManager] Erreur connexion vers " + ip + ":" + port + " : " + e.getMessage());
            }
        });
        selector.wakeup();
    }

    public void connectToMultiplePeers(List<String> peerAddrs) {
        for (String addr : peerAddrs) {
            String[] ap = addr.split(":");
            if (ap.length == 2) {
                if (isConnected(addr)|| ap[1].equals(String.valueOf(listenPort))) continue;
                try {
                    connectToPeer(ap[0], Integer.parseInt(ap[1]));
                } catch (IOException e) {
                    Logger.log("[PeerManager] Erreur connexion à " + addr + " : " + e.getMessage());
                }
             }
        }
    }

    public boolean isConnected(String addr) {
        SelectionKey key = peersByAddr.get(addr);
        return key != null && key.isValid();
    }

    //Handlers for selector

    private void handleAccept() throws IOException {
        SocketChannel client = serverChannel.accept();
        if (client == null) return;
        if (numConnections.get() >= MAX_CONNECTIONS) {
            Logger.log("[PeerManager] Refus de connexion de " + client.getRemoteAddress() + " : nombre maximum de connexions atteint");
            client.close();
            return;
        }

        client.configureBlocking(false);
        SelectionKey key = client.register(selector, SelectionKey.OP_READ);
        key.attach(new PeerSession());
        peers.put(client, key);
        peersByAddr.put(client.getRemoteAddress().toString().substring(1).trim(), key);

        Logger.log("[PeerManager] Connexion entrante : "
                + client.getRemoteAddress());
    }

    private void handleConnect(SelectionKey key) throws IOException {
        SocketChannel channel = (SocketChannel) key.channel();
        PeerSession session = (PeerSession) key.attachment();
        if (session == null) {
            session = new PeerSession();
            key.attach(session);
        }    

        if (channel.finishConnect()) {
            key.interestOps(SelectionKey.OP_READ);
            peers.put(channel, key);
            peersByAddr.put(channel.getRemoteAddress().toString().substring(1).trim(), key);
            numConnections.incrementAndGet();
            Logger.log("[PeerManager] Connexion établie vers "
                    + channel.getRemoteAddress());
        }
    }

    private void handleRead(SelectionKey key) throws IOException {

        SocketChannel channel = (SocketChannel) key.channel();
        PeerSession session = (PeerSession) key.attachment();

        ByteBuffer buffer = ByteBuffer.allocate(4096);
        int bytesRead = channel.read(buffer);

        if (bytesRead == -1) {
            Logger.log("[PeerManager] Déconnexion de " + channel.getRemoteAddress());
            handleDisconnect(key);
            return;
        }

        buffer.flip();

        while (buffer.hasRemaining()) {
            if (session.state == PeerSession.State.READING_HEADER) {

                char c = (char) buffer.get();
                session.accumulator.append(c);

                if (c == '\n') {

                    String message = session.accumulator.toString().trim();
                    session.accumulator.setLength(0);

                    Logger.log("[PeerManager] Reçu de "
                            + channel.getRemoteAddress() + " : " + message);

                    if (message.startsWith("data")) {
                        preparePayload(session, message);
                    } else {
                        dispatch(message, key);
                    }
                }
            }

            else {

                int toRead = Math.min(
                        session.payloadBuffer.remaining(),
                        buffer.remaining()
                );

                byte[] tmp = new byte[toRead];
                buffer.get(tmp);
                session.payloadBuffer.put(tmp);

                if (!session.payloadBuffer.hasRemaining()) {

                    session.payloadBuffer.flip();

                    byte[] payload = new byte[session.expectedPayloadSize];
                    session.payloadBuffer.get(payload);

                    String header = session.currentHeader;

                    threadPool.submit(() ->handleData(header, payload, key));

                    session.state = PeerSession.State.READING_HEADER;
                    session.payloadBuffer = null;
                    session.currentHeader = null;
                }
            }
        }
    }

    private void dispatch(String message, SelectionKey key) {

        Logger.log("DISPATCH:" +message);
        if (message.startsWith("interested"))
            threadPool.submit(() -> handleInterested(message, key));
        else if (message.startsWith("have"))
            threadPool.submit(() -> handleHave(message, key));
        else if (message.startsWith("getpieces"))
            threadPool.submit(() -> handleGetPieces(message, key));
    }

    // handle incoming messages from connected peers

    private void handleInterested(String message , SelectionKey key){
        String hash = message.split(" ")[1];
        FileInfo file = downloadManager.fileManager.getFile(hash);
        if (file ==null) return;
        String bm64 = file.encodeBufferMapBase64();
        scheduleWrite(key,("have " + hash + " " + bm64 + "\n").getBytes(StandardCharsets.UTF_8));
    }
    private void handleHave(String message, SelectionKey key) {
        PeerSession session = (PeerSession) key.attachment();
        String[] parts = message.split(" ");
        String hash = parts[1];
        String buffermapString64 = parts[2];

        FileInfo fi = downloadManager.fileManager.getFile(hash);
        if (fi == null){
            Logger.log("[PeerManager] Reçu have pour fichier inconnu : " + hash);
            return;
        }

        BitSet bitSet = FileInfo.decodeBufferMapBase64(buffermapString64, fi.getTotalPieces());
        downloadManager.updateRarity(hash, bitSet);
        session.peerBufferMaps.put(hash, bitSet);

        int allowed = session.maxPipeline - session.currentRequests.get();
        if (allowed <= 0) return;

        List<Integer> pieces = downloadManager.choosePieces(hash, bitSet, allowed);
        if (pieces.isEmpty()){
            try{
                handleDisconnect(key);
            } catch (Exception e) {
                Logger.log("[PeerManager] Erreur lors de la déconnexion de " + key.channel() + ": " + e.getMessage());
            }
            return;
        }
        pieces = pieces.subList(0, Math.min(pieces.size(), allowed));

        session.getInFlight(hash).addAll(pieces);
        session.currentRequests.addAndGet(pieces.size());

        StringBuilder getpieces = new StringBuilder("getpieces " + hash + " [");
        for (int i : pieces) getpieces.append(i).append(" ");
        getpieces.append("]\n");

        scheduleWrite(key, getpieces.toString().getBytes(StandardCharsets.UTF_8));
        Logger.log("[PeerManager] Demande " + pieces.size() + " pièces de " + hash);
    }

    private void handleGetPieces(String message, SelectionKey key){
        int open = message.indexOf('[');
        int close = message.indexOf(']'); 
        String hash = message.split(" ")[1];
        String indices = message.substring(open + 1, close).trim();
        String[] idxArray = indices.split(" ");
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        StringBuilder header = new StringBuilder("data " + hash + " [");
        for (int i = 0; i < idxArray.length; i++) { 
            int idx = Integer.parseInt(idxArray[i]);
            try{
                byte[] piece = downloadManager.fileManager.readPiece(hash, idx);
                payload.write(piece);
                header.append(idx).append(" ").append(piece.length);
                if (i < idxArray.length - 1) header.append(" ");
            } catch (IOException e){
                Logger.log("Failed to load piece"+ idx+" with error: " +e);
            }
        }
        header.append("]");
        byte[] headerBytes = (header + "\n").getBytes();
        byte[] payloadBytes = payload.toByteArray();

        ByteBuffer combined = ByteBuffer.allocate(headerBytes.length + payloadBytes.length);
        combined.put(headerBytes);
        combined.put(payloadBytes);

        scheduleWrite(key, combined.array());
    }

    public void handleData(String header, byte[] payload, SelectionKey key) {
        int open = header.indexOf('[');
        int close = header.indexOf(']');
        String hash = header.split(" ")[1];
        String meta = header.substring(open + 1, close).trim();
        String[] tokens = meta.split(" ");

        PeerSession session = (PeerSession) key.attachment();
        Set<Integer> receivedPieces = new HashSet<>();

        int offset = 0;
        for (int i = 0; i < tokens.length; i += 2) {
            int idx = Integer.parseInt(tokens[i]);
            int length = Integer.parseInt(tokens[i + 1]);
            byte[] piece = Arrays.copyOfRange(payload, offset, offset + length);
            try {
                downloadManager.fileManager.savePiece(hash, idx, piece);
                receivedPieces.add(idx);
            } catch (Exception e) {
                Logger.log("Unable to save piece " + idx + " with error: " + e);
            }
            offset += length;
        }

        if (session != null) {
            session.currentRequests.updateAndGet(v -> Math.max(0, v - receivedPieces.size()));
            session.getInFlight(hash).removeAll(receivedPieces);
        }

        downloadManager.releaseInFlightPieces(hash,receivedPieces);
        downloadManager.checkCompletion(hash);

        //redemande de piece manquante 
        if (session != null) {
            BitSet peerMap = session.peerBufferMaps.get(hash);
            if (peerMap != null) {
                int available = session.maxPipeline - session.currentRequests.get();
                if (available > 0) {
                    List<Integer> morePieces = downloadManager.choosePieces(hash, peerMap, available);
                    if (!morePieces.isEmpty()) {
                        morePieces = morePieces.subList(0, Math.min(morePieces.size(), available));
                        session.getInFlight(hash).addAll(morePieces);
                        session.currentRequests.addAndGet(morePieces.size());
                        StringBuilder req = new StringBuilder("getpieces " + hash + " [");
                        for (int p : morePieces) req.append(p).append(" ");
                        req.append("]\n");
                        scheduleWrite(key, req.toString().getBytes(StandardCharsets.UTF_8));
                    }
                    else{
                        session.exhaustedHashes.add(hash);
                    }
                }
            }
        }
    }

    private void preparePayload(PeerSession session, String message) {

        session.currentHeader = message;

        int open = message.indexOf('[');
        int close = message.indexOf(']');

        String meta = message.substring(open + 1, close).trim();
        String[] tokens = meta.split(" ");

        int totalSize = 0;

        for (int i = 1; i < tokens.length; i += 2) {
            totalSize += Integer.parseInt(tokens[i]);
        }

        session.expectedPayloadSize = totalSize;
        session.payloadBuffer = ByteBuffer.allocate(totalSize);

        session.state = PeerSession.State.READING_PAYLOAD;
    }

    ////Send commands to peers

    private void scheduleWrite(SelectionKey key, byte[] data) {

        if (key==null){
            Logger.log("key null\n");
            return;
        }
        pendingChanges.add(() -> {

            PeerSession session = (PeerSession) key.attachment();

            session.pendingWrites.add(ByteBuffer.wrap(data));

            key.interestOps(SelectionKey.OP_WRITE);

        });
        selector.wakeup();

    }

    private void handleWrite(SelectionKey key) throws IOException {

        SocketChannel channel = (SocketChannel) key.channel();
        PeerSession session = (PeerSession) key.attachment();

        ByteBuffer buffer = session.pendingWrites.peek();

        if (buffer == null) {
            key.interestOps(SelectionKey.OP_READ);
            return;
        }

        channel.write(buffer);

        if (!buffer.hasRemaining()) {
            session.pendingWrites.poll();
        }

        if (session.pendingWrites.isEmpty()) {
            key.interestOps(SelectionKey.OP_READ);
            Logger.log("[PeerManager] Envoi terminé vers " + channel.getRemoteAddress());
        }
    }

    public void sendToAll(String message) {
        byte[] data = (message + "\n").getBytes(StandardCharsets.UTF_8);

        pendingChanges.add(() -> {
            for (SelectionKey key : peers.values()) {
                PeerSession session = (PeerSession) key.attachment();
                session.pendingWrites.add(ByteBuffer.wrap(data));
                key.interestOps(SelectionKey.OP_WRITE);
            }
        });

        selector.wakeup();
    }
    public void send(String message, String addr) {
        SelectionKey key= peersByAddr.get(addr);
        byte[] data = (message + "\n").getBytes(StandardCharsets.UTF_8);
        scheduleWrite(key, data);
    }

    public void sendInterested(String hash, String addr){
        String cmd= "interested "+ hash;
        send(cmd, addr);
    }


    public void handleDisconnect(SelectionKey key) throws IOException {
        SocketChannel channel = (SocketChannel) key.channel();
        PeerSession session = (PeerSession) key.attachment();

        Logger.log("[PeerManager] Déconnexion de " + channel.getRemoteAddress());

        if (session != null) {
            for (Map.Entry<String, Set<Integer>> entry : session.inFlightPieces.entrySet()) {
                String hash = entry.getKey();
                Set<Integer> pieces = entry.getValue();
                if (!pieces.isEmpty()) {
                    Logger.log("[PeerManager] Libération de " + pieces.size()
                        + " pièces in-flight pour " + hash + " suite à déconnexion");
                    downloadManager.releaseInFlightPieces(hash, pieces);
                }
            }
            for (Map.Entry<String, BitSet> entry : session.peerBufferMaps.entrySet()) {
                downloadManager.decrementRarity(entry.getKey(), entry.getValue());
            }
        }

        key.cancel();
        channel.close();
        peers.remove(channel);

        String addrToRemove = null;
        for (Map.Entry<String, SelectionKey> e : peersByAddr.entrySet()) {
            if (e.getValue() == key) { addrToRemove = e.getKey(); break; }
        }
        if (addrToRemove != null) peersByAddr.remove(addrToRemove);
        numConnections.decrementAndGet();
    }
    
    
    public Set<String> disconnectExhaustedPeers(String hash, Set<String> activeHashes) {
        Set<String> disconnected = new HashSet<>();
        for (Map.Entry<SocketChannel, SelectionKey> entry : new ArrayList<>(peers.entrySet())) {
            SelectionKey key = entry.getValue();
            PeerSession session = (PeerSession) key.attachment();
            if (session == null) continue;
            if (!session.exhaustedHashes.contains(hash) && !isUselessForAllHashes(key, activeHashes)) continue;

            try {
                String addr = ((SocketChannel) key.channel())
                    .getRemoteAddress().toString().substring(1).trim();
                handleDisconnect(key);
                disconnected.add(addr);
                Logger.log("[PeerManager] Peer " + addr + " évincé (épuisé pour " + hash + ")");
            } catch (IOException e) {
                Logger.log("[PeerManager] Erreur eviction : " + e.getMessage());
            }
        }
        return disconnected;
    }

    public boolean isUselessForAllHashes(SelectionKey key, Set<String> activeHashes) {
        PeerSession session = (PeerSession) key.attachment();
        if (session == null) return true;

        for (String h : activeHashes) {
            Set<Integer> inFlight = session.inFlightPieces.get(h);
            if (inFlight != null && !inFlight.isEmpty()) return false;
            if (session.peerBufferMaps.isEmpty()) return false;
            if (session.peerBufferMaps.containsKey(h) 
                    && !session.exhaustedHashes.contains(h)) return false;
        }
        return true;
    }

    public void stop() {
        running = false;
        try {
            selector.close();
            serverChannel.close();
        } catch (IOException ignored) {}
        Logger.log("[PeerManager] Arrêté.");
    }

    public int connectedCount() {
    return peers.size();   
    }
}
