package files;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Gère les téléchargements actifs : choisit les pièces à demander, évite les doublons,
 * suit la progression.
 */
public class DownloadManager {

    public final FileManager fileManager;
    // Pièces en vol (demandées mais pas encore reçues) par fichier
    private final Map<String, Set<Integer>> inFlight = new ConcurrentHashMap<>(); // pour gerer multi-threading

    public DownloadManager(FileManager fileManager) {
        this.fileManager = fileManager;
    }

    /**
     * Démarre ou reprend le suivi d'un téléchargement.
     * Appeler avant la première utilisation de choosePieces.
     */
    public void startDownload(String key) {
        inFlight.putIfAbsent(key, ConcurrentHashMap.newKeySet());
    }

    /**
     * Choisit les pièces à demander à un pair.
     * @param key clé du fichier
     * @param remoteBufferMap bufferMap du pair (BitSet)
     * @return liste des indices de pièces à demander (peut être vide)
     */
    public List<Integer> choosePieces(String key, BitSet remoteBufferMap) {
        FileInfo fi = fileManager.getFile(key);
        if (fi == null) return Collections.emptyList();

        Set<Integer> flying = inFlight.getOrDefault(key, Collections.emptySet());
        BitSet local = fi.getBufferMap();
        int total = fi.getTotalPieces();
        List<Integer> chosen = new ArrayList<>();

        for (int i = 0; i < total; i++) {
            if (remoteBufferMap.get(i) && !local.get(i) && !flying.contains(i)) {
                chosen.add(i);
            }
        }

        // Marquer ces pièces comme en vol
        flying.addAll(chosen);
        return chosen;
    }

    /**
     * Signale qu'une pièce a été reçue et sauvegardée.
     * À appeler après FileManager.savePiece().
     */
    public void markReceived(String key, int pieceIndex) {
        Set<Integer> flying = inFlight.get(key);
        if (flying != null) flying.remove(pieceIndex);
    }

    /**
     * Vérifie si toutes les pièces du fichier sont présentes.
     */
    public boolean isComplete(String key) {
        FileInfo fi = fileManager.getFile(key);
        return fi != null && fi.isComplete();
    }

    /**
     * Retourne la progression du téléchargement (0‑100).
     */
    public int progressPercent(String key) {
        FileInfo fi = fileManager.getFile(key);
        if (fi == null || fi.getTotalPieces() == 0) return 0;
        return (int) (100L * fi.getBufferMap().cardinality() / fi.getTotalPieces());
    }

    /**
     * Retourne l'ensemble des pièces actuellement en vol pour un fichier.
     */
    public Set<Integer> getInFlight(String key) {
        Set<Integer> s = inFlight.get(key);
        return s == null ? Collections.emptySet() : Collections.unmodifiableSet(s);
    }
}
