package logger;

public class Logger {
    public static synchronized void log(String msg) {
        System.out.println(msg);
    }
}