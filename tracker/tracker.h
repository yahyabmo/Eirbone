#ifndef _TRACKER_H_
#define _TRACKER_H_

#include "peers.h"
#include <netinet/in.h>
#include <pthread.h>

extern pthread_mutex_t g_peers_mutex;

struct tracker{
  int sockfd;
  struct sockaddr_in addr;
  struct peers *peers;
};

#endif
