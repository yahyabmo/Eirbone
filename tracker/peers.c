#include "peers.h"
#include <stdlib.h>
#include <stdio.h>

/* for init a peer, it is when tracker receive anounce so later not now */

// to verify this modele!!! each time peer will send the file he has
/* add or concatane */
void addPeer(struct peers **peers, struct peers *peer){
  if (peer == NULL) return;

  peer->prev = NULL;
  peer->next = *peers;

  if (*peers != NULL)
    (*peers)->prev = peer;

  *peers = peer;
  LOG(GREEN "[peers]" RESET " addPeer " YELLOW "fd=%d" RESET " " YELLOW "port=%d" RESET "\n",
      peer->acceptfd, peer->listenPort);
}
/* suppose that the peer exists!! */
void removePeer(struct peers **peers, struct peers *peer) {
  if (peers == NULL || *peers == NULL || peer == NULL)
    return;
  LOG(GREEN "[peers]" RESET " removePeer begin " YELLOW "fd=%d" RESET " " YELLOW "port=%d" RESET "\n", peer->acceptfd, peer->listenPort);
  if (peer->prev != NULL)
    peer->prev->next = peer->next;
  else
    *peers = peer->next;
  if (peer->next != NULL)
    peer->next->prev = peer->prev;

  /* libérer les fichiers seed */
  int seed_count = 0;
  struct seedFiles *s = peer->seedFiles;
  while (s) { struct seedFiles *n = s->next; free(s); s = n; seed_count++; }

  /* libérer les fichiers leech */
  int leech_count = 0;
  struct leechFiles *l = peer->leechFiles;
  while (l) { struct leechFiles *n = l->next; free(l); l = n; leech_count++; }

#ifdef DEBUG
  LOG(GREEN "[peers]" RESET " removePeer freed " YELLOW "seed_count=%d" RESET " " YELLOW "leech_count=%d" RESET "\n",
      seed_count, leech_count);
#endif
  free(peer);
  LOG(GREEN "[peers]" RESET " removePeer done\n");
}
