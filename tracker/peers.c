#include "peers.h"

#include <arpa/inet.h>
#include <stdio.h>
#include <stdlib.h>

static void peer_ip_to_str(const struct peers *peer, char *buf, size_t bufsz) {
    if (!peer || !buf || bufsz == 0) {
        return;
    }

    if (!inet_ntop(AF_INET, &peer->addr.sin_addr, buf, bufsz)) {
      // au lieu de laisser buf vide dans le cas echec on ecrit ?
        buf[0] = '?';
    }
}


void freeSeedList(struct seedFiles *head) {
    while (head) {
        struct seedFiles *next = head->next;
        free(head);
        head = next;
    }
}

void freeLeechList(struct leechFiles *head) {
    while (head) {
        struct leechFiles *next = head->next;
        free(head);
        head = next;
    }
}

void addPeer(struct peers **peers, struct peers *peer) {
    char ip[INET_ADDRSTRLEN];

    if (peers == NULL || peer == NULL) {
        return;
    }

    peer->prev = NULL;
    peer->next = *peers;

    if (*peers != NULL) {
        (*peers)->prev = peer;
    }

    *peers = peer;

    peer_ip_to_str(peer, ip, sizeof(ip));
    LOG(GREEN "[peers]" RESET " addPeer "
        YELLOW "peer=%s:%d" RESET "\n",
        ip, peer->listenPort);
}

// en cas announce on met a jour s'il existe deja peer
struct peers *findPeerByAddrPort(struct peers *head, struct in_addr addr, int listenPort) {
    for (struct peers *p = head; p != NULL; p = p->next) {
        if (p->addr.sin_addr.s_addr == addr.s_addr &&
            p->listenPort == listenPort) {
            return p;
        }
    }
    return NULL;
}

// utilise dans removePeer
void destroyPeer(struct peers *peer) {
    if (peer == NULL) {
        return;
    }

    freeSeedList(peer->seedFiles);
    freeLeechList(peer->leechFiles);

    free(peer);
}

void removePeer(struct peers **peers, struct peers *peer) {
    char ip[INET_ADDRSTRLEN];

    if (peers == NULL || *peers == NULL || peer == NULL) {
        return;
    }

    peer_ip_to_str(peer, ip, sizeof(ip));
    LOG(GREEN "[peers]" RESET " removePeer begin "
        YELLOW "peer=%s:%d" RESET "\n",
        ip, peer->listenPort);

    if (peer->prev != NULL) {
        peer->prev->next = peer->next;
    } else {
        *peers = peer->next;
    }

    if (peer->next != NULL) {
        peer->next->prev = peer->prev;
    }

    peer->next = NULL;
    peer->prev = NULL;

    destroyPeer(peer);

    LOG(GREEN "[peers]" RESET " removePeer done\n");
}
