#ifndef _PROTOCOLE_H_
#define _PROTOCOLE_H_

#include "tracker.h"
#include <pthread.h>

extern pthread_mutex_t g_peers_mutex;

int handleAnnounce(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf);

#endif
