#ifndef _TRACKER_H_
#define _TRACKER_H_

#include "peers.h"
#include <netinet/in.h>


struct tracker{
  int sockfd;
  struct sockaddr_in addr;
  struct peers *peers;
};

#endif
