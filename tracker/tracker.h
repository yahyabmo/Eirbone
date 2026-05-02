#ifndef _TRACKER_H_
#define _TRACKER_H_

#include "common.h"
#include <netinet/in.h>
#include <pthread.h>

struct peer_table;
struct file_table;

// mutex global protegeant peers et files entre les thread
extern pthread_mutex_t g_peers_mutex;


struct tracker {
  int sockfd;
  struct sockaddr_in   addr;
  struct peer_table   *peers;
  struct file_table   *files;
};

#endif
