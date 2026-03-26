package peer;

import logger.Logger;

import java.io.*;
import java.net.*;
import java.nio.*;
import java.nio.channels.*;
import java.util.*;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;


public class PeerManager implements Runnable {

    private Selector            selector;
    private ServerSocketChannel serverChannel;
    private volatile boolean    running = false;

    private final int listenPort;
    private int threadPoolSize;
    private ExecutorService threadPool;
    private final ConcurrentLinkedQueue<Runnable> pendingChanges =new ConcurrentLinkedQueue<>();

    public PeerManager(int listenPort, int threadPoolSize) {
        this.threadPoolSize= threadPoolSize;
        this.listenPort = listenPort;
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
                }

            } catch (IOException e) {
                if (running) System.err.println("[PeerManager] Erreur selector : " + e.getMessage());
            }
        }
    }

    private void handleAccept() throws IOException {
        SocketChannel client = serverChannel.accept();
        if (client == null) return;

        client.configureBlocking(false);
        client.register(selector, SelectionKey.OP_READ);

        Logger.log("[PeerManager] Connexion entrante : "
                + client.getRemoteAddress());
    }

    private void handleConnect(SelectionKey key) throws IOException {
        SocketChannel channel = (SocketChannel) key.channel();

        if (channel.finishConnect()) {
            key.interestOps(SelectionKey.OP_READ);
            Logger.log("[PeerManager] Connexion établie vers "
                    + channel.getRemoteAddress());
        }
    }

    private void handleRead(SelectionKey key) throws IOException {
        SocketChannel channel = (SocketChannel) key.channel();
        ByteBuffer    buffer  = ByteBuffer.allocate(1024);

        int bytesRead = channel.read(buffer);

        if (bytesRead == -1) {
            Logger.log("[PeerManager] Déconnexion de "
                    + channel.getRemoteAddress());
            key.cancel();
            channel.close();
            return;
        }

        buffer.flip();
        String message = new String(buffer.array(), 0, buffer.limit()).trim();
        Logger.log("[PeerManager] Reçu de "
                + channel.getRemoteAddress() + " : " + message);

        if (message.startsWith("interested")) threadPool.submit(()->handleInterested(message));
        if (message.startsWith("have"))       threadPool.submit(()->handleHave(message));
        if (message.startsWith("getpieces"))  threadPool.submit(()->handleGetPieces(message));
    }


    public void connectToPeer(String ip, int port) throws IOException {
        SocketChannel channel = SocketChannel.open();
        channel.configureBlocking(false);

        channel.register(selector, SelectionKey.OP_CONNECT);
        channel.connect(new InetSocketAddress(ip, port));
        selector.wakeup();
        Logger.log("[PeerManager] Connexion vers " + ip + ":" + port + " initiée...");
    }

    private void handleInterested(String message ){}
    private void handleHave(String message){}
    private void handleGetPieces(String message){}
    public void stop() {
        running = false;
        try {
            selector.close();
            serverChannel.close();
        } catch (IOException ignored) {}
        Logger.log("[PeerManager] Arrêté.");
    }
}