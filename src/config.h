#ifndef _CONFIG_H_
#define _CONFIG_H_

#define DEFAULT_CONFIG "config.ini"

struct config {
    char address[64];
    int  port;
    int  queue;
};

void loadConfig(const char *path, struct config *cfg);

#endif
