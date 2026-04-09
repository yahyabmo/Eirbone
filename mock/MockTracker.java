import java.io.*;
import java.net.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Mock tracker pour tester le peer P2P.
 * Répond aux commandes :
 *   announce / update → ok
 *   look → list [fichier...]
 *   getfile → peers clé [ip:port]
 */
public class MockTracker {
    private static final int PORT = 12345;

    // Informations du fichier partagé (seed)
    // Adaptez ces valeurs à votre fichier test.dat
    private static final String FILE_NAME = "test.dat";
    private static final long   FILE_LEN  = 5120;        // taille en octets
    private static final int    PIECE_SZ  = 1024;
    private static final String FILE_KEY  = "32ca18808933aa12e979375d07048a11"; // clé réelle
    private static final String SEED_IP   = "127.0.0.1";
    private static final int    SEED_PORT = 2222;

    public static void main(String[] args) throws IOException {
        ExecutorService pool = Executors.newCachedThreadPool();
        try (ServerSocket server = new ServerSocket(PORT)) {
            System.out.println("[MockTracker] Écoute sur le port " + PORT);
            while (true) {
                Socket client = server.accept();
                pool.submit(() -> handleClient(client));
            }
        }
    }

    private static void handleClient(Socket client) {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(client.getInputStream()));
             PrintWriter out = new PrintWriter(client.getOutputStream(), true)) {
            String line;
            while ((line = in.readLine()) != null) {
                System.out.println("[MockTracker] << " + line);
                String response = null;

                if (line.startsWith("announce") || line.startsWith("update")) {
                    response = "ok";
                }
                else if (line.startsWith("look")) {
                    // Réponse list avec un seul fichier
                    response = String.format("list [%s %d %d %s]",
                            FILE_NAME, FILE_LEN, PIECE_SZ, FILE_KEY);
                }
                else if (line.startsWith("getfile")) {
                    String[] parts = line.split(" ");
                    if (parts.length >= 2) {
                        String key = parts[1];
                        response = String.format("peers %s [%s:%d]", key, SEED_IP, SEED_PORT);
                    } else {
                        response = "error bad_format";
                    }
                }
                else {
                    // Commande inconnue → ignorée silencieusement (protocole)
                    continue;
                }

                if (response != null) {
                    out.println(response);
                    System.out.println("[MockTracker] >> " + response);
                }
            }
        } catch (IOException e) {
            System.err.println("[MockTracker] Erreur client : " + e.getMessage());
        }
    }
}
