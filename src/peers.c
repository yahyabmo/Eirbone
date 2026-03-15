#include <netinet/in.h>
#include <stdlib.h>
#include <stdio.h>

#define MD5 33
#define MAX_FILE_CHAR_NUM 255

/* Defintion of structures */
struct fileExist{
  char key[MD5];
  char fileName[MAX_FILE_CHAR_NUM];
  unsigned int size;
  struct fileExist *next;          /* if next==NULL so last node */
};

struct peers{
  int sockfd;                   /* par accept? */
  // stock ip and port of the peer
  struct sockaddr_in addr;

  // seed and leech files
  struct fileExist *seed_keys;
  struct fileExist *leech_keys;

  /* if next==NULL qnd prev==NULL => one peer */
  struct peers *next;     /* next==NULL => the last  connected peer */
  struct peers *prev;     /* prev==NULL => the first connected peer */
};

/* for init a peer, it is when tracker receive anounce so later not now */

/* add or concatane */
void addPeer(struct peers *peers, struct peers *peer){
  struct peers *tmp = peers;
  while(tmp->next != NULL)
    tmp = tmp->next;
  peer->prev = tmp;
  tmp->next=peer;
}
/* suppose that the peer exists!! */
void removePeer(struct peers *peers){
  struct peers *tmp = peers;
  /* if the peer is the last peer */
  if(peers->next == NULL){
    peers = peers->prev;
    if(peers != NULL)
      peers->next = NULL;
    free(tmp);
    return;
  }

  /* if the peer is the first peer */
  if(peers->prev == NULL){
    peers = peers->next;
    if(peers != NULL)
      peers->prev = NULL;
    free(tmp);
    return;
  }

  /* between two */
  peers->prev->next = peers->next;
  peers->next->prev = peers->prev;
  peers = peers->prev;
  free(tmp);
}


