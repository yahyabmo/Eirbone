#include "peers.h"
#include <stdlib.h>
#include <stdio.h>

/* for init a peer, it is when tracker receive anounce so later not now */

/* add or concatane */
void addPeer(struct peers **peers, struct peers *peer){
  if (peer == NULL) return;

  peer->prev = NULL;
  peer->next = *peers;

  if (*peers != NULL)
    (*peers)->prev = peer;
  
 *peers = peer;
}
/* suppose that the peer exists!! */
void removePeer(struct peers **peers, struct peers *peer) {
    if (peers == NULL || *peers == NULL || peer == NULL) return;
    if (peer->prev != NULL)
        peer->prev->next = peer->next;
    else
        *peers = peer->next;
    if (peer->next != NULL)
        peer->next->prev = peer->prev;
    free(peer);
}

