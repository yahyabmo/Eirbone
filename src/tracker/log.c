#include "log.h"
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <time.h>

static FILE *logfile = NULL;
static int log_verbose = 0;
static pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;

static void timestamp(FILE *f) {
    time_t t = time(NULL);
    struct tm tmv;

    localtime_r(&t, &tmv);

    fprintf(f, "[%04d-%02d-%02d %02d:%02d:%02d] ",
            tmv.tm_year + 1900,
            tmv.tm_mon + 1,
            tmv.tm_mday,
            tmv.tm_hour,
            tmv.tm_min,
            tmv.tm_sec);
}

void logInit(const char *path) {
    pthread_mutex_lock(&log_mutex);

    if (logfile) {
        fclose(logfile);
        logfile = NULL;
    }

    logfile = fopen(path, "a");
    if (!logfile) {
        fprintf(stderr, "[log] cannot open '%s'\n", path);
    }

    pthread_mutex_unlock(&log_mutex);
}

void logClose(void) {
    pthread_mutex_lock(&log_mutex);

    if (logfile) {
        fclose(logfile);
        logfile = NULL;
    }

    pthread_mutex_unlock(&log_mutex);
}

void logSetVerbose(int enabled) {
    pthread_mutex_lock(&log_mutex);
    log_verbose = enabled ? 1 : 0;
    pthread_mutex_unlock(&log_mutex);
}

void logMsg(const char *fmt, ...) {
    pthread_mutex_lock(&log_mutex);

    va_list args_file;
    va_list args_stderr;

    va_start(args_file, fmt);
    va_copy(args_stderr, args_file);

    if (logfile) {
        timestamp(logfile);
        vfprintf(logfile, fmt, args_file);
        fflush(logfile);
    }

    if (log_verbose) {
        timestamp(stderr);
        vfprintf(stderr, fmt, args_stderr);
        fflush(stderr);
    }

    va_end(args_stderr);
    va_end(args_file);

    pthread_mutex_unlock(&log_mutex);
}
