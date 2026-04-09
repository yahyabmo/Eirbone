#ifndef _PEERS_H_
#define _PEERS_H_

#include <netinet/in.h>
#include "log.h"

#define MD5 33
#define MAX_FILE_CHAR_NUM 256
#define MAX_BUF 4096

#define RESET  "\033[0m"
#define RED    "\033[31m"
#define GREEN  "\033[32m"
#define YELLOW "\033[33m"
#define BLUE   "\033[34m"

extern int verbose;

/* LOG : affiche en terminal si verbose ET écrit dans le fichier */
#define LOG(fmt, ...) \
    do { \
        logMsg(fmt, ##__VA_ARGS__); \
    } while (0)

enum fileType { SEED, LEECH };

struct fileExist {
    char key[MD5];
    char fileName[MAX_FILE_CHAR_NUM];
    unsigned int length;
    unsigned int pieceSize;
};

struct seedFiles {
    struct fileExist meta;
    struct seedFiles *prev;
    struct seedFiles *next;
};

struct leechFiles {
    char key[MD5];
    struct leechFiles *prev;
    struct leechFiles *next;
};

/* peer metier enregistre chez le tracker */
struct peers {
    struct sockaddr_in addr;   /* IP du peer */
    int listenPort;            /* port d'écoute du peer */

    struct seedFiles *seedFiles;
    struct leechFiles *leechFiles;

    struct peers *next;
    struct peers *prev;
};

void addPeer(struct peers **peers, struct peers *peer);
void removePeer(struct peers **peers, struct peers *peer);

struct peers *findPeerByAddrPort(struct peers *head, struct in_addr addr, int listenPort);

#endif
