#ifndef _PROTOCOLE_H_
#define _PROTOCOLE_H_

#include "tracker.h"

int handleAnnounce(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf);
int handleLook(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf);
int handleGetFile(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf);

#endif
