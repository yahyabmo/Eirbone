#include "peers.h"
#include <netinet/in.h>


struct tracker{
  struct sockaddr_in addr;

  struct peers *peers;
  struct fileExist *files;
  
};
