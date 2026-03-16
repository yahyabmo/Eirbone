package files;

public class FileInfo {

    private final String name;
    private final long   length;
    private final int    pieceSize;
    private final String hash;

    public FileInfo(String name, long length, int pieceSize, String hash) {
        this.name      = name;
        this.length    = length;
        this.pieceSize = pieceSize;
        this.hash      = hash;
    }

    /** Sérialise au format protocole : "$name $length $pieceSize $hash" */
    public String toToken() {
        return name + " " + length + " " + pieceSize + " " + hash;
    }

    public String getName() { return name; }
    public String getHash() { return hash; }
}
