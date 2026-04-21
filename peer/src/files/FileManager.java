package files;

import java.io.IOException;
import java.nio.file.*;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Gestionnaire central des fichiers gérés par le pair (seed et leech).
 * Responsabilités :
 *  -Scanner les dossiers shared/ et downloads/ au démarrage
 *  -Maintenir un registre (map) des fichiers par clé MD5
 *  -Créer un nouveau téléchargement (état LEECH)
 *  -Lire/écrire des pièces via les objets FileInfo
 *  -Déplacer un fichier terminé de downloads/ vers shared/
 */
public class FileManager {

    private final Path sharedDir;      // répertoire des fichiers complets (seed)
    private final Path downloadsDir;   // répertoire racine des téléchargements en cours
    private final Map<String, FileInfo> files = new ConcurrentHashMap<>();

    /**
     * @param sharedDir    dossier où sont stockés les fichiers partagés (seed)
     * @param downloadsDir dossier où sont stockés les téléchargements en cours
     */
    public FileManager(Path sharedDir, Path downloadsDir) throws IOException {
        this.sharedDir = sharedDir;
        this.downloadsDir = downloadsDir;
        Files.createDirectories(sharedDir);
        Files.createDirectories(downloadsDir);
    }

    /**
     * Parcourt les dossiers shared/ et downloads/ pour charger tous les fichiers connus.
     * - Pour downloads/ : chaque sous-dossier contenant un meta.json est rechargé.
     * - Pour shared/ : chaque fichier ordinaire (sauf .meta.json) est transformé en FileInfo.
     *   Si un .meta.json existe déjà, il est utilisé pour recharger l'état.
     */
    public void scanAll() throws IOException, NoSuchAlgorithmException {
        // 1. Scanner downloads/ (téléchargements en cours)
        if (Files.isDirectory(downloadsDir)) {
            try (DirectoryStream<Path> stream = Files.newDirectoryStream(downloadsDir)) {
                for (Path sub : stream) {
                    if (Files.isDirectory(sub)) {
                        Path meta = sub.resolve("meta.json");
                        if (Files.isRegularFile(meta)) {
                            FileInfo fi = FileInfo.loadMeta(meta);
                            files.put(fi.getKey(), fi);
                        }
                    }
                }
            }
        }

        // 2. Scanner shared/ (fichiers complets)
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(sharedDir)) {
            for (Path entry : stream) {
                if (!Files.isRegularFile(entry)) continue;
                String name = entry.getFileName().toString();
                if (name.endsWith(".meta.json")) continue; // ignorer les méta

                Path meta = entry.resolveSibling(name + ".meta.json");
                if (Files.isRegularFile(meta)) {
                    // reprise depuis meta.json existant
                    FileInfo fi = FileInfo.loadMeta(meta);
                    files.put(fi.getKey(), fi);
                } else {
                    // nouveau fichier seed : calcul MD5, création meta.json
                    FileInfo fi = FileInfo.fromExistingFile(entry);
                    files.put(fi.getKey(), fi);
                }
            }
        }
    }

    /**
     * Enregistre un fichier déjà présent comme SEED.
     * Utile pour ajouter manuellement un fichier après le démarrage.
     */
    public FileInfo registerSharedFile(Path path)
            throws IOException, NoSuchAlgorithmException {
        FileInfo fi = FileInfo.fromExistingFile(path);
        files.put(fi.getKey(), fi);
        return fi;
    }

    /**
     * Initialise un nouveau téléchargement (état LEECH).
     * Si un fichier avec la même clé existe déjà, il est retourné (idempotent).
     */
    public FileInfo createDownload(String key, String filename, long length)
            throws IOException {
        FileInfo existing = files.get(key);
        if (existing != null) return existing;

        FileInfo fi = FileInfo.forDownload(filename, key, length, downloadsDir);
        files.put(key, fi);
        return fi;
    }

    /**
     * Sauvegarde une pièce reçue (délègue à FileInfo.storePiece).
     * Si le téléchargement est complet, le fichier est déplacé dans shared/.
     */

    public void savePiece(String key, int index, byte[] data) throws IOException, NoSuchAlgorithmException {
        FileInfo fi = getFileOrThrow(key);
        fi.storePiece(index, data);

        // Si le téléchargement vient de se terminer, on déplace dans shared/
        if (fi.isComplete() && fi.getState() == FileState.SEED) {
            moveToShared(key);
        }
    }

    /**
     * Lit une pièce (délègue à FileInfo.getPiece).
     */
    public byte[] readPiece(String key, int index) throws IOException {
        return getFileOrThrow(key).getPiece(index);
    }

    /**
     * Déplace un fichier terminé du dossier downloads/ vers shared/.
     * Met à jour le registre et les métadonnées.
     */
    private void moveToShared(String key) throws IOException,NoSuchAlgorithmException {
        FileInfo fi = getFileOrThrow(key);
        if (!fi.isComplete()) {
            throw new IllegalStateException("Fichier incomplet : " + key);
        }

        Path source      = fi.getPath();               // downloads/<key>/<filename>
        Path destination = sharedDir.resolve(fi.getFilename());

        // Déplacement atomique
        Files.move(source, destination, StandardCopyOption.REPLACE_EXISTING);

        // Supprimer l'ancien meta.json et le dossier de téléchargement
        Path oldMeta = fi.getDownloadFolder().resolve("meta.json");
        Files.deleteIfExists(oldMeta);
        Files.deleteIfExists(fi.getDownloadFolder()); // ne supprime que s'il est vide

        // Créer un nouveau FileInfo pour le fichier dans shared/
        FileInfo moved = FileInfo.fromExistingFile(destination);
        files.put(key, moved);
    }

    // -----------------------------------------------------------------------
    // Getters 
    // -----------------------------------------------------------------------

    public FileInfo getFile(String key) {
        return files.get(key);
    }

    public List<FileInfo> getAllFiles() {
        return new ArrayList<>(files.values());
    }

    public List<FileInfo> getSeedFiles() {
        return files.values().stream()
                .filter(f -> f.getState() == FileState.SEED)
                .collect(Collectors.toList());
    }

    public Path getSharedDir()    { return sharedDir; }
    public Path getDownloadsDir() { return downloadsDir; }


    public List<String> getLeechKeys() {
        return files.values().stream()
            .filter(f -> f.getState() == FileState.LEECH)
            .map(FileInfo::getKey)
            .collect(Collectors.toList());
    }


    private FileInfo getFileOrThrow(String key) {
        FileInfo fi = files.get(key);
        if (fi == null) {
            throw new IllegalArgumentException("Unknown key in FileManager : " + key);
        }
        return fi;
    }



}
