#ifndef _PROTOCOLE_H_
#define _PROTOCOLE_H_

#include "tracker.h"

void handleAnnounce(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf);

#endif
