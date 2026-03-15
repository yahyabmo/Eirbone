#include "log.h"
#include <stdio.h>
#include <stdarg.h>
#include <time.h>

static FILE *logfile = NULL;

void logInit(const char *path) {
    logfile = fopen(path, "a");
    if (!logfile)
        fprintf(stderr, "[log] cannot open '%s'\n", path);
}

void logClose(void) {
    if (logfile) { fclose(logfile); logfile = NULL; }
}

static void timestamp(void) {
    time_t     t  = time(NULL);
    struct tm *tm = localtime(&t);
    fprintf(logfile, "[%04d-%02d-%02d %02d:%02d:%02d] ",
            tm->tm_year + 1900, tm->tm_mon + 1, tm->tm_mday,
            tm->tm_hour, tm->tm_min, tm->tm_sec);
}

/* écrit dans le fichier log — sans couleurs ANSI */
void logMsg(const char *fmt, ...) {
    if (!logfile) return;
    timestamp();
    va_list args;
    va_start(args, fmt);
    vfprintf(logfile, fmt, args);
    va_end(args);
    fflush(logfile);
}
