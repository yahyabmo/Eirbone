package logger;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Niveaux : DEBUG < INFO < WARN < ERROR
 *  - DEBUG  : messages très verbeux (trafic NIO, chaque pièce, dispatch…)
 *             Activé uniquement si setLevel(Level.DEBUG) est appelé.
 *  - INFO   : événements normaux (connexion, téléchargement, progression…)
 *  - WARN   : situations anormales récupérables (message mal formé, retry…)
 *  - ERROR  : erreurs graves (IOexception, fermeture forcée…)
 */
public class Logger {

    public enum Level { DEBUG, INFO, WARN, ERROR }

    private static Level currentLevel = Level.INFO;
    private static PrintWriter fileWriter = null;

    private static final DateTimeFormatter FMT =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    
    private static boolean consoleOutput = false;

    // ── Configuration ────────────────────────────────────────────────────────

    public static synchronized void setLevel(Level level) {
        currentLevel = level;
    }

    public static void setConsoleOutput(boolean enabled) {
        consoleOutput = enabled;
    }

    /**
     * Ouvre (ou crée) le fichier de log. Append si le fichier existe déjà.
     * @param path chemin vers le fichier (ex : "logs/peer.log")
     */
    public static synchronized void setLogFile(String path) {
        try {
            java.nio.file.Files.createDirectories(
                java.nio.file.Paths.get(path).getParent() != null
                    ? java.nio.file.Paths.get(path).getParent()
                    : java.nio.file.Paths.get(".")
            );
            fileWriter = new PrintWriter(new FileWriter(path, true), true);
        } catch (IOException e) {
            System.err.println("[Logger] Impossible d'ouvrir le fichier de log : " + path);
        }
    }

    // ── API publique ─────────────────────────────────────────────────────────

    public static void debug(String message) { log(Level.DEBUG, message); }
    public static void info (String message) { log(Level.INFO,  message); }
    public static void warn (String message) { log(Level.WARN,  message); }
    public static void error(String message) { log(Level.ERROR, message); }

    /**
     * Compatibilité avec l'ancien Logger.log() — mappe sur INFO.
     * @deprecated Préférer Logger.info(), Logger.warn() ou Logger.error()
     */
    @Deprecated
    public static void log(String message) { log(Level.INFO, message); }

    // ── Implémentation ───────────────────────────────────────────────────────

    private static synchronized void log(Level level, String message) {
        if (level.ordinal() < currentLevel.ordinal()) return;

        String line = String.format("[%s][%-5s] %s",
            LocalDateTime.now().format(FMT),
            level.name(),
            message
        );

        if (consoleOutput) System.out.println(line);

        if (fileWriter != null) {
            fileWriter.println(line);
        }
    }

    public static synchronized void close() {
        if (fileWriter != null) {
            fileWriter.flush();
            fileWriter.close();
            fileWriter = null;
        }
    }
}