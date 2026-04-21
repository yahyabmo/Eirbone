package files;   

import org.json.JSONObject;

import java.io.*;
import java.nio.file.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.BitSet;

public class FileInfo {
    public static final int PIECE_SIZE = 1024;

    private final String filename;
    private final String key;          // hash MD5 du fichier complet
    private final Path   path;         // emplacement du fichier assemblé - seed 
    private final Path   downloadFolder; // dossier contenant les pièces individuelles (pour leech)
    private       Path   metaFile;     // chemin vers meta.json
    private final long   length;       // taille totale en octets
    private       FileState state;     // SEED ou LEECH
    private final BitSet bufferMap;    // 1 bit par pièce : 1 = présente, 0 = absente
    private final Object bufferMapLock = new Object();

    
    // constructeur 
    private FileInfo(String filename, String key, Path path, Path downloadFolder,
                     Path metaFile, long length, FileState state, BitSet bufferMap) {
        this.filename = filename;
        this.key = key;
        this.path = path;
        this.downloadFolder = downloadFolder;
        this.metaFile = metaFile;
        this.length = length;
        this.state = state;
        this.bufferMap = bufferMap;
    }

    // -------------------------------------------------------------------------
    // methodes statiques 
    // -------------------------------------------------------------------------

    /**
     * Crée un FileInfo pour un fichier déjà présent (SEED).
     * Calcule le MD5, le nombre de pièces, et remplit le buffermap (tous les bits à 1).
     * Sauvegarde meta.json à côté du fichier.
     */
    public static FileInfo fromExistingFile(Path filePath)
            throws IOException, NoSuchAlgorithmException {

        if (!Files.isRegularFile(filePath)) {
            throw new FileNotFoundException("Fichier introuvable : " + filePath);
        }

        String filename = filePath.getFileName().toString();
        long   length   = Files.size(filePath);
        String key      = computeMd5(filePath);

        int    n         = computeTotalPieces(length);
        BitSet bufferMap = new BitSet(n);
        bufferMap.set(0, n);               // toutes les pièces présentes

        Path metaFile      = filePath.resolveSibling(filename + ".meta.json");
        Path downloadFolder = filePath.getParent();   // shared/ dans ce cas

        FileInfo fi = new FileInfo(filename, key, filePath, downloadFolder,
                                   metaFile, length, FileState.SEED, bufferMap);
        fi.saveMeta();
        return fi;
    }

    /**
     * Crée un FileInfo pour un nouveau téléchargement (LEECH).
     * Crée le dossier downloads/<key>/ et le meta.json à l'intérieur.
     * Le buffermap est vide.
     */
    public static FileInfo forDownload(String filename, String key, long length, Path downloadsDir)
            throws IOException {

        Path downloadFolder = downloadsDir.resolve(key);
        Files.createDirectories(downloadFolder);

        Path filePath = downloadFolder.resolve(filename);   // fichier final (pas encore complet)
        Path metaFile = downloadFolder.resolve("meta.json");

        int    n         = computeTotalPieces(length);
        BitSet bufferMap = new BitSet(n);   // tous les bits à 0

        FileInfo fi = new FileInfo(filename, key, filePath, downloadFolder,
                                   metaFile, length, FileState.LEECH, bufferMap);
        fi.saveMeta();
        return fi;
    }

    /**
     * Recharge un FileInfo depuis un fichier meta.json existant.
     */
    public static FileInfo loadMeta(Path metaFilePath) throws IOException {
        String raw = Files.readString(metaFilePath);
        JSONObject json = new JSONObject(raw);

        String    filename     = json.getString("filename");
        String    key          = json.getString("key");
        long      length       = json.getLong("length");
        FileState state        = FileState.valueOf(json.getString("state"));
        String    bufferMapB64 = json.getString("bufferMap");

        Path filePath       = Paths.get(json.getString("path"));
        Path downloadFolder = metaFilePath.getParent();

        int    n         = computeTotalPieces(length);
        BitSet bufferMap = decodeBufferMapBase64(bufferMapB64, n);

        return new FileInfo(filename, key, filePath, downloadFolder,
                            metaFilePath, length, state, bufferMap);
    }

    // -------------------------------------------------------------------------
    // utils statique methodes 
    // -------------------------------------------------------------------------

    /**
     * Calcule le MD5 d'un fichier.
     */
    public static String computeMd5(Path path) throws IOException, NoSuchAlgorithmException  {
        MessageDigest md = MessageDigest.getInstance("MD5");
        try (InputStream in = new BufferedInputStream(Files.newInputStream(path))) {
            byte[] buf = new byte[8192];
            int    read;
            while ((read = in.read(buf)) != -1) {
                md.update(buf, 0, read);
            }
        }
        byte[] digest = md.digest();
        StringBuilder sb = new StringBuilder(32);
        for (byte b : digest) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    /**
     * Nombre total de pièces d'un fichier de taille donnée.
     */
    private static int computeTotalPieces(long length) {
        return (int) ((length + PIECE_SIZE - 1) / PIECE_SIZE);
    }

    /**
     * Encode le bufferMap en Base64 avec ordre MSB-first (bit 0 = bit de poids fort du premier octet).
     */
    public String encodeBufferMapBase64() {
        int    n      = getTotalPieces();
        int    byteCount = (n + 7) / 8;
        byte[] bytes = new byte[byteCount];
        for (int i = 0; i < n; i++) {
            if (bufferMap.get(i)) {
                bytes[i / 8] |= (byte) (1 << (7 - (i % 8)));   // MSB-first
            }
        }
        return Base64.getEncoder().encodeToString(bytes);
    }

    /**
     * Décode un bufferMap encodé en Base64 (MSB-first).
     */
    public static BitSet decodeBufferMapBase64(String data, int totalPieces) {
        byte[] bytes = Base64.getDecoder().decode(data);
        BitSet bs = new BitSet(totalPieces);
        for (int i = 0; i < totalPieces; i++) {
            int byteIdx = i / 8;
            int bitIdx  = 7 - (i % 8);
            if (byteIdx < bytes.length && (bytes[byteIdx] & (1 << bitIdx)) != 0) {
                bs.set(i);
            }
        }
        return bs;
    }

    // -------------------------------------------------------------------------
    // Méthodes d'instance
    // -------------------------------------------------------------------------

    /**
     * Retourne une copie du bufferMap (défensive).
     */
    public BitSet getBufferMap() {
        return (BitSet) bufferMap.clone();
    }

    /**
     * Retourne la pièce d'index donné sous forme de tableau d'octets de taille PIECE_SIZE.
     * Pour un seed, lecture directe dans le fichier complet.
     * Pour un leech, lecture du fichier piece_XXXXXX correspondant.
     * La dernière pièce est complétée par des zéros (bourrage).
     */
    public byte[] getPiece(int index) throws IOException {
        if (!bufferMap.get(index)) {
            throw new IllegalStateException("Pièce " + index + " absente pour le fichier " + key);
        }

        byte[] piece = new byte[PIECE_SIZE];   // rempli de zéros par défaut

        if (state == FileState.SEED) {
            try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "r")) {
                raf.seek((long) index * PIECE_SIZE);
                raf.read(piece);
            }
        } else {
            Path pFile = piecePath(index);
            byte[] raw = Files.readAllBytes(pFile);
            System.arraycopy(raw, 0, piece, 0, raw.length);
            // le reste du tableau est déjà à 0 (bourrage)
        }
        return piece;
    }

    /**
     * Enregistre une pièce reçue (réponse DATA).
     * Écrit les données réelles (sans bourrage) dans un fichier piece_XXXXXX,
     * met à jour le bufferMap, sauvegarde meta.json.
     * Si toutes les pièces sont reçues, assemble le fichier final et passe à l'état SEED.
     */
    public void storePiece(int index, byte[] data) throws IOException {
        if (index < 0 || index >= getTotalPieces()) {
            throw new IllegalArgumentException("Index de pièce invalide : " + index);
        }
        if (bufferMap.get(index)) {
            return;   // déjà possédée, ignorer
        }

        int realLen = realPieceLength(index);
        Files.write(piecePath(index), java.util.Arrays.copyOf(data, realLen),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        synchronized (bufferMapLock) {
            bufferMap.set(index);
        }
        saveMeta();

        if (isComplete()) {
            assemble();
            state = FileState.SEED;
            saveMeta();
        }
    }

    /**
     * check si toutes les pièces sont présentes.
     */
    public boolean isComplete() {
        synchronized (bufferMapLock) {
            return bufferMap.cardinality() == getTotalPieces();
        }
    }

    /**
     * Sauvegarde les métadonnées dans meta.json.
     */
    public void saveMeta() throws IOException {
        JSONObject json = new JSONObject();
        json.put("filename",  filename);
        json.put("key",       key);
        json.put("path",      path.toAbsolutePath().toString());
        json.put("length",    length);
        json.put("pieceSize", PIECE_SIZE);
        json.put("state",     state.name());
        json.put("bufferMap", encodeBufferMapBase64());
        Files.writeString(metaFile, json.toString(2));
    }

    /**
     * Assemble le fichier final à partir des pièces individuelles,
     * puis supprime ces fichiers.
     */
    private void assemble() throws IOException {
        try (OutputStream out = new BufferedOutputStream(
                Files.newOutputStream(path, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING))) {
            for (int i = 0; i < getTotalPieces(); i++) {
                out.write(Files.readAllBytes(piecePath(i)));
            }
        }
        // Nettoyage des pièces individuelles
        for (int i = 0; i < getTotalPieces(); i++) {
            Files.deleteIfExists(piecePath(i));
        }
    }

    /**
     * Chemin du fichier de pièce individuelle pour un leech.
     */
    private Path piecePath(int index) {
        return downloadFolder.resolve(String.format("piece_%06d", index));
    }

    /**
     * Taille réelle (en octets) de la pièce index.
     * Toutes les pièces font PIECE_SIZE sauf la dernière qui peut être plus petite.
     */
    public int realPieceLength(int index) {
        if (index < getTotalPieces() - 1) return PIECE_SIZE;
        long rem = length % PIECE_SIZE;
        return rem == 0 ? PIECE_SIZE : (int) rem;
    }

    /**
     * Nombre total de pièces.
     */
    public int getTotalPieces() {
        return computeTotalPieces(length);
    }

    // -------------------------------------------------------------------------
    // Getters 
    // -------------------------------------------------------------------------

    public String    getFilename()       { return filename; }
    public String    getKey()            { return key; }
    public Path      getPath()           { return path; }
    public Path      getDownloadFolder() { return downloadFolder; }
    public long      getLength()         { return length; }
    public FileState getState()          { return state; }
    public void      setState(FileState s) { this.state = s; }

    @Override
    public String toString() {
        return String.format(
            "FileInfo{name='%s', key='%s', length=%d, pieces=%d/%d, state=%s}",
            filename, key, length, bufferMap.cardinality(), getTotalPieces(), state);
    }
    public String toToken(){
        return filename + " " + length + " " + PIECE_SIZE + " " + key; 
    }

    // Dans FileInfo.java
    public int getOwnedPieceCount() {
        synchronized (bufferMapLock) {
            return bufferMap.cardinality(); // BitSet.cardinality() = nombre de bits à 1
        }
    }
}
