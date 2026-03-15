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
        if (verbose) fprintf(stderr, fmt, ##__VA_ARGS__); \
    } while(0)
/* Defintion of structures */

enum fileType{SEED,LEECH};

// meta donne des exercices
struct fileExist{
  char key[MD5];
  char fileName[MAX_FILE_CHAR_NUM];
  unsigned int length;
  unsigned int pieceSize;
};

struct seedFiles{
  struct fileExist meta;
  struct seedFiles *prev;
  struct seedFiles *next;
};

struct leechFiles{
  char key[MD5];
  struct leechFiles *prev;
  struct leechFiles *next;
};

struct peers{
  int acceptfd;                  
  // stock ip and port of the peer
  struct sockaddr_in addr;
  int listenPort;
  
  // seed and leech files
  struct seedFiles *seedFiles;
  struct leechFiles *leechFiles;

  /* if next==NULL qnd prev==NULL => one peer */
  struct peers *next;     /* next==NULL => the last  connected peer */
  struct peers *prev;     /* prev==NULL => the first connected peer */
};
void addPeer(struct peers **peers, struct peers *peer);
void removePeer(struct peers **peers, struct peers *peer);

#endif
