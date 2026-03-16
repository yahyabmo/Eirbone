public class FileInfo {
    public String key, fileName;
    public long length;
    public int pieceSize = 1024; // fixé par le sjt

    public FileInfo(String name, long len, String k) {
        this.fileName = name;
        this.length = len;
        this.key = k;
    }
}
