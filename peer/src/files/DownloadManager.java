package files;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import logger.Logger;

/**
 * Gère les téléchargements actifs : choisit les pièces à demander, évite les doublons,
 * suit la progression.
 */
public class DownloadManager {

    public final FileManager fileManager;
    // Pièces en vol (demandées mais pas encore reçues) par fichier
    private final Map<String, Set<Integer>> inFlight = new ConcurrentHashMap<>(); // pour gerer multi-threading
    private final Map<String, Map<Integer, Integer>> pieceRarity = new ConcurrentHashMap<>();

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
    }*/
   /** choosePieces exclut les pièces déjà réservées ou possédées */

    public List<Integer> choosePieces(String hash, BitSet peerHas, int maxCount) {
        FileInfo fi = fileManager.getFile(hash);
        if (fi == null) return Collections.emptyList();

        Set<Integer> reserved = inFlight.computeIfAbsent(
            hash, k -> Collections.newSetFromMap(new ConcurrentHashMap<>())
        );

        synchronized (reserved) {
            BitSet owned = fi.getBufferMap();
            Map<Integer, Integer> rarityMap =
                pieceRarity.getOrDefault(hash, Collections.emptyMap());

            List<Integer> candidates = new ArrayList<>();
            for (int i = peerHas.nextSetBit(0); i >= 0; i = peerHas.nextSetBit(i + 1)) {
                if (!owned.get(i) && !reserved.contains(i)) {
                    candidates.add(i);
                }
            }

            candidates.sort(Comparator.comparingInt(
                idx -> rarityMap.getOrDefault(idx, 0)
            ));

            List<Integer> result = new ArrayList<>(
                candidates.subList(0, Math.min(candidates.size(), maxCount))
            );
            reserved.addAll(result);
            return result;
        }
    }

    public void updateRarity(String hash, BitSet peerHas) {
        Map<Integer, Integer> rarity = pieceRarity.computeIfAbsent(
            hash, k -> new ConcurrentHashMap<>()
        );

        for (int i = peerHas.nextSetBit(0); i >= 0; i = peerHas.nextSetBit(i + 1)) {
            rarity.merge(i, 1, Integer::sum);
        }
    }

    public void decrementRarity(String hash, BitSet peerHas) {
        Map<Integer, Integer> rarity = pieceRarity.get(hash);
        if (rarity == null) return;
        for (int i = peerHas.nextSetBit(0); i >= 0; i = peerHas.nextSetBit(i + 1)) {
            rarity.merge(i, -1, (a, b) -> (a + b <= 0) ? null : a + b);
        }
    }
    /** Appelé par handleDisconnect pour libérer les pièces jamais reçues */
    public void releaseInFlightPieces(String hash, Set<Integer> pieces) {
        Set<Integer> reserved = inFlight.get(hash);
        synchronized (reserved) {
            if (reserved != null) {
                reserved.removeAll(pieces);
                Logger.log("[DownloadManager] " + pieces.size() + " pièces libérées pour retry sur " + hash);
            }
        }
    }

    public void checkCompletion(String hash) {
        FileInfo fi = fileManager.getFile(hash);
        if (fi != null && fi.isComplete()) {
            inFlight.remove(hash);
            Logger.log("[DownloadManager] Téléchargement terminé : " + fi.getFilename());
        }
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

    // Dans DownloadManager.java
    public Set<Integer> getReservedPieces(String hash) {
        return inFlight.getOrDefault(hash, Collections.emptySet());
    }
}
