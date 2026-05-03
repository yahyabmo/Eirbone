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
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;


public class PeerManager implements Runnable {

    private Selector            selector;
    private ServerSocketChannel serverChannel;
    private volatile boolean    running = false;

    private ScheduledExecutorService scheduleBroadcast;
    private static final int HAVE_INTERVAL_SEC = 10;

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
        scheduleBroadcast = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread th = new Thread(r, "ScheduleBroadcast");
            th.setDaemon(true);
            return th;
        });
        scheduleBroadcast.scheduleAtFixedRate(
            this::broadcastHave,
            HAVE_INTERVAL_SEC, HAVE_INTERVAL_SEC, TimeUnit.SECONDS
        );

        Logger.info("[PeerManager] En écoute sur le port " + listenPort);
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

                if (!running) break;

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

            } catch (ClosedSelectorException e) {
                break;
            } catch (IOException e) {
                if (running) Logger.error("[PeerManager] Erreur selector : " + e.getMessage());
            }
        }
    }

    public void connectToPeer(String ip, int port) throws IOException {
        if (numConnections.get() >= MAX_CONNECTIONS) {
            Logger.warn("[PeerManager] Nombre maximum de connexions atteint, impossible de se connecter à " + ip + ":" + port);
            return;
        }
        if (isConnected(ip + ":" + port) || port == listenPort) return;

       pendingChanges.add(() -> {
            try {
                SocketChannel channel = SocketChannel.open();
                channel.configureBlocking(false);
                channel.register(selector, SelectionKey.OP_CONNECT);
                channel.connect(new InetSocketAddress(ip, port));
                Logger.info("[PeerManager] Connexion vers " + ip + ":" + port + " initiée...");
            } catch (IOException e) {
                Logger.error("[PeerManager] Erreur connexion vers " + ip + ":" + port + " : " + e.getMessage());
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
                    Logger.warn("[PeerManager] Erreur connexion à " + addr + " : " + e.getMessage());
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
            Logger.warn("[PeerManager] Refus de connexion de " + client.getRemoteAddress() + " : nombre maximum de connexions atteint");
            client.close();
            return;
        }

        client.configureBlocking(false);
        SelectionKey key = client.register(selector, SelectionKey.OP_READ);
        key.attach(new PeerSession());
        peers.put(client, key);
        peersByAddr.put(client.getRemoteAddress().toString().substring(1).trim(), key);
        numConnections.incrementAndGet();

        Logger.info("[PeerManager] Connexion entrante : "
                + client.getRemoteAddress());
    }

    private void handleConnect(SelectionKey key) throws IOException {
        SocketChannel channel = (SocketChannel) key.channel();
        PeerSession session = (PeerSession) key.attachment();
        if (session == null) {
            session = new PeerSession();
            key.attach(session);
        }    
        try{
            if (channel.finishConnect()) {
                key.interestOps(SelectionKey.OP_READ);
                peers.put(channel, key);
                peersByAddr.put(channel.getRemoteAddress().toString().substring(1).trim(), key);
                numConnections.incrementAndGet();
                Logger.info("[PeerManager] Connexion établie vers "
                        + channel.getRemoteAddress());
            }
        } catch (IOException e) {
            Logger.warn("[PeerManager] Connexion refusée par " + channel.getRemoteAddress());
            key.cancel();
            channel.close();
        }
    }

    private void handleRead(SelectionKey key) throws IOException {

        SocketChannel channel = (SocketChannel) key.channel();
        PeerSession session = (PeerSession) key.attachment();

        ByteBuffer buffer = ByteBuffer.allocate(4096);
        int bytesRead = channel.read(buffer);

        if (bytesRead == -1) {
            Logger.info("[PeerManager] Déconnexion de " + channel.getRemoteAddress());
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
                    if (message.isEmpty()) continue;
                    if (!isKnownCommand(message)){
                        handleMalformed(key, message);
                        continue;
                    }
                    session.onGoodMessage();

                    Logger.debug("[PeerManager] Reçu de "
                            + channel.getRemoteAddress() + " : " + message);

                    if (message.startsWith("data")) {
                        try{
                            preparePayload(key, message);
                        } catch (IllegalArgumentException e){
                             handleMalformed(key, message); 
                        }
                    }
                    else {
                        dispatch(message, key);
                    }
                }
            }

            else {

                int toRead = Math.min(session.payloadBuffer.remaining(), buffer.remaining());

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

    private boolean isKnownCommand(String message) {
        return message.startsWith("interested ")
            || message.startsWith("have ")
            || message.startsWith("getpieces ")
            || message.startsWith("data ");
    }

    private void handleMalformed(SelectionKey key, String raw) {
        PeerSession session = (PeerSession) key.attachment();
        int count = session.consecutiveMalformed.incrementAndGet();

        Logger.warn("[PeerManager] Message mal formé (#" + count + ") : '"
            + raw.substring(0, Math.min(raw.length(), 80)) + "'");

        if (count >= PeerSession.MAX_MALFORMED) {
            Logger.warn("[PeerManager] Fermeture connexion après "
                + PeerSession.MAX_MALFORMED + " messages mal formés consécutifs");
            try { handleDisconnect(key); } catch (IOException ignored) {}
        }
    }

    private void dispatch(String message, SelectionKey key) {
        if (message.startsWith("interested"))
            threadPool.submit(() -> handleInterested(message, key));
        else if (message.startsWith("have"))
            threadPool.submit(() -> handleHave(message, key));
        else if (message.startsWith("getpieces"))
            threadPool.submit(() -> handleGetPieces(message, key));
    }

    // handle incoming messages from connected peers

    private void handleInterested(String message , SelectionKey key){
        String[] parts = message.split(" ");
        if (parts.length < 2) { handleMalformed(key, message); return; }
        String hash = parts[1];
        FileInfo file = downloadManager.fileManager.getFile(hash);
        if (file ==null) return;
        String bm64 = file.encodeBufferMapBase64();
        scheduleWrite(key,("have " + hash + " " + bm64 + "\n").getBytes(StandardCharsets.UTF_8));
    }
    private void handleHave(String message, SelectionKey key) {
        PeerSession session = (PeerSession) key.attachment();
        String[] parts = message.split(" ");
        if (parts.length < 3) { handleMalformed(key, message); return; }

        String hash = parts[1];
        String buffermapString64 = parts[2];

        FileInfo fi = downloadManager.fileManager.getFile(hash);
        if (fi == null){
            Logger.debug("[PeerManager] Reçu have pour fichier inconnu : " + hash);
            return;
        }

        BitSet bitSet;
        try{
            bitSet = FileInfo.decodeBufferMapBase64(buffermapString64, fi.getTotalPieces());
        } catch (IllegalArgumentException e) {
            handleMalformed(key, message);
            return;
        }
        BitSet owned = fi.getBufferMap();
        BitSet newPieces = (BitSet) bitSet.clone();
        newPieces.andNot(owned); // pièces que le pair a et qu'on n'a pas
        if (!newPieces.isEmpty()) {
            session.exhaustedHashes.remove(hash);
            Logger.debug("[PeerManager] Peer réactivé pour " + hash + " (nouvelles pièces disponibles)");
        }
        if (session.exhaustedHashes.contains(hash)) {
            Logger.debug("[PeerManager] Peer déjà épuisé pour " + hash + ", malgré le have reçu");
            return;
        }
        downloadManager.updateRarity(hash, bitSet);
        session.peerBufferMaps.put(hash, bitSet);

        List<Integer> pieces = downloadManager.choosePieces(hash, bitSet, session.maxPipeline);
        if (pieces.isEmpty()){
            session.exhaustedHashes.add(hash);
            Logger.debug("[PeerManager] Peer épuisé pour " + hash + " (plus de pièces disponibles)");
            return;
        }

        session.getInFlight(hash).addAll(pieces);

        StringBuilder getpieces = new StringBuilder("getpieces " + hash + " [");
        for (int i : pieces) getpieces.append(i).append(" ");
        getpieces.append("]\n");

        scheduleWrite(key, getpieces.toString().getBytes(StandardCharsets.UTF_8));
        Logger.info("[PeerManager] Demande " + pieces.size() + " pièces de " + hash);
    }

    private void handleGetPieces(String message, SelectionKey key){
        int open = message.indexOf('[');
        int close = message.indexOf(']'); 
        String[] headerParts = message.split(" ");

        if (open == -1 || close == -1 || close <= open || headerParts.length < 2) {
            handleMalformed(key, message);
            return;
        }
        String hash = headerParts[1];
        String indices = message.substring(open + 1, close).trim();
        String[] idxArray = indices.split(" ");
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        StringBuilder header = new StringBuilder("data " + hash + " [");
        for (int i = 0; i < idxArray.length; i++) {
            int idx;
            try{idx = Integer.parseInt(idxArray[i]); }
            catch (NumberFormatException e){ 
                handleMalformed(key, message);
                return;
            }
            try{
                byte[] piece = downloadManager.fileManager.readPiece(hash, idx);
                payload.write(piece);
                header.append(idx).append(" ").append(piece.length);
                if (i < idxArray.length - 1) header.append(" ");
            } catch (IOException e){
                Logger.error("Failed to load piece"+ idx+" with error: " +e);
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
        if (open == -1 || close == -1) {
            handleMalformed(key, header);
            return;
        }
        String hash = header.split(" ")[1];
        String meta = header.substring(open + 1, close).trim();
        String[] tokens = meta.split(" ");
        if (tokens.length % 2 != 0) {
            handleMalformed(key, header);
            return;
        }

        PeerSession session = (PeerSession) key.attachment();
        Set<Integer>    received      = new HashSet<>();

        int offset = 0;
        for (int i = 0; i < tokens.length; i += 2) {
            int idx, length;
            try{
                idx = Integer.parseInt(tokens[i]);
                length = Integer.parseInt(tokens[i + 1]);
            } catch (NumberFormatException e){ 
                handleMalformed(key, header);
                return;
            }
            byte[] piece = Arrays.copyOfRange(payload, offset, offset + length);
            try {
                downloadManager.fileManager.savePiece(hash, idx, piece);
                received.add(idx);
            } catch (Exception e) {
                Logger.error("Unable to save piece " + idx + " with error: " + e);
            }
            offset += length;
        }

        if (session != null) {
            session.getInFlight(hash).removeAll(received);
        }

        downloadManager.releaseInFlightPieces(hash,received);
        downloadManager.checkCompletion(hash);

        //redemande de piece manquante 
        if (session != null) {
            BitSet peerMap = session.peerBufferMaps.get(hash);
            if (peerMap != null) {
                List<Integer> morePieces = downloadManager.choosePieces(hash, peerMap, session.maxPipeline);
                if (!morePieces.isEmpty()) {
                    session.getInFlight(hash).addAll(morePieces);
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

    private void preparePayload(SelectionKey key, String message) {
        PeerSession session = (PeerSession) key.attachment();

        session.currentHeader = message;

        int open = message.indexOf('[');
        int close = message.indexOf(']');
        if (open == -1 || close == -1 || close <= open) handleMalformed(key, message);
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
            Logger.warn("[PeerManager] scheduleWrite appelé avec une clé nulle");
            return;
        }
        pendingChanges.add(() -> {

            PeerSession session = (PeerSession) key.attachment();
            if (session == null || !key.isValid()) return;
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
        if (key== null) {
            Logger.warn("[PeerManager] send() : peer inconnu " + addr);
            return;
        }
        byte[] data = (message + "\n").getBytes(StandardCharsets.UTF_8);
        scheduleWrite(key, data);
    }

    public void sendInterested(String hash, String addr){
        String cmd= "interested "+ hash;
        send(cmd, addr);
    }
    private void broadcastHave() {
        if (peers.isEmpty()) return;

        for (Map.Entry<SocketChannel, SelectionKey> entry : peers.entrySet()) {
            SelectionKey key     = entry.getValue();
            PeerSession  session = (PeerSession) key.attachment();
            if (session == null || !key.isValid()) continue;

            for (String hash : session.peerBufferMaps.keySet()) {
                FileInfo fi = downloadManager.fileManager.getFile(hash);
                if (fi == null) continue;

                // N'envoyer que si on a progressé (au moins une pièce de plus)
                String bm64 = fi.encodeBufferMapBase64();
                scheduleWrite(key, ("have " + hash + " " + bm64 + "\n")
                    .getBytes(StandardCharsets.UTF_8));
            }
        }
        Logger.debug("[PeerManager] Broadcast have envoyé à " + peers.size() + " pair(s)");
    }


    public void handleDisconnect(SelectionKey key) throws IOException {
        SocketChannel channel = (SocketChannel) key.channel();
        PeerSession session = (PeerSession) key.attachment();

        Logger.log("[PeerManager] Déconnexion de " + channel.getRemoteAddress());

        String addr = "<inconnu>";
        try { addr = String.valueOf(channel.getRemoteAddress()); } catch (IOException ignored) {}

        if (session != null) {
            for (Map.Entry<String, Set<Integer>> entry : session.inFlightPieces.entrySet()) {
                String hash = entry.getKey();
                Set<Integer> pieces = entry.getValue();
                if (!pieces.isEmpty()) {
                    downloadManager.releaseInFlightPieces(hash, pieces);
                    Logger.debug("[PeerManager] Libération de " + pieces.size() + " pièces in-flight pour " + hash + " suite à déconnexion de " + addr);
                }
            }
            for (Map.Entry<String, BitSet> entry : session.peerBufferMaps.entrySet()) {
                downloadManager.decrementRarity(entry.getKey(), entry.getValue());
            }
        }

        key.cancel();
        channel.close();
        peers.remove(channel);

        peersByAddr.entrySet().removeIf(e -> e.getValue() == key);
        numConnections.decrementAndGet();
        Logger.info("[PeerManager] Déconnexion de " + addr
            + " — pairs actifs : " + numConnections.get());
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
                Logger.info("[PeerManager] Peer " + addr + " évincé (épuisé pour " + hash + ")");
            } catch (IOException e) {
                Logger.error("[PeerManager] Erreur eviction : " + e.getMessage());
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
        try { selector.wakeup(); } catch (Exception ignored) {}
        try { selector.close(); }      catch (IOException ignored) {}
        try { serverChannel.close(); } catch (IOException ignored) {}
        Logger.info("[PeerManager] Arrêté.");
    }

    public int connectedCount() {
        return peers.size();   
    }
}
