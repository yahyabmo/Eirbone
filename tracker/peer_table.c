#include "peer_table.h"
#include "file_table.h"
#include "common.h"

#include <arpa/inet.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

static size_t hash_addr_port(struct in_addr addr, int port, size_t n_buckets) {

  unsigned int a = (unsigned int)addr.s_addr;
    unsigned int p = (unsigned int)port;
    
    return (size_t)((a ^ p) % n_buckets);
}

// Création / destruction

struct peer_table *pt_create(size_t n_buckets) {
    struct peer_table *pt;

    if (n_buckets == 0) {
        return NULL;
    }

    pt = malloc(sizeof(*pt));
    if (pt == NULL) {
        LOG(RED "[tracker]" RESET " peer index unavailable: memory unavailable\n");
        return NULL;
    }

    pt->n_buckets = n_buckets;
    pt->buckets = calloc(n_buckets, sizeof(*pt->buckets));
    if (pt->buckets == NULL) {
        LOG(RED "[tracker]" RESET " peer index unavailable: memory unavailable\n");
        free(pt);
        return NULL;
    }

#ifdef DEBUG
    LOG(GREEN "[tracker]" RESET " peer index initialized "
        YELLOW "buckets=%zu" RESET "\n", n_buckets);
#endif
    return pt;
}

// Libère la liste de peer_file_ref d'un peer
static void free_peer_file_refs(struct peer_entry *p) {
    struct peer_file_ref *r = p->files;
    while (r != NULL) {
        struct peer_file_ref *next = r->next;
        free(r);
        r = next;
    }
    p->files = NULL;
    p->files_count = 0;
}

// apres free table hashage de peer
void pt_destroy(struct peer_table *pt) {
    if (pt == NULL) {
        return;
    }

    for (size_t i = 0; i < pt->n_buckets; i++) {
        struct peer_entry *p = pt->buckets[i];
        while (p != NULL) {
            struct peer_entry *next = p->next;
            free_peer_file_refs(p);
            free(p);
            p = next;
        }
    }
    free(pt->buckets);
    free(pt);

#ifdef DEBUG
    LOG(GREEN "[tracker]" RESET " peer index destroyed\n");
#endif
}

// pour Lookup
struct peer_entry *pt_find(struct peer_table *pt, struct in_addr addr, int listen_port) {
    size_t b;

    if (pt == NULL) {
        return NULL;
    }

    b = hash_addr_port(addr, listen_port, pt->n_buckets);
    // de meme gerer la collision
    for (struct peer_entry *p = pt->buckets[b]; p != NULL; p = p->next) {
        if (p->addr.sin_addr.s_addr == addr.s_addr && p->listen_port == listen_port) {
            return p;
        }
    }
    return NULL;
}

// Insert Remove

struct peer_entry *pt_insert(struct peer_table *pt, struct sockaddr_in addr, int listen_port) {
    struct peer_entry *p;
    size_t b;

    if (pt == NULL) {
        return NULL;
    }

    // eviter double insertion
    if (pt_find(pt, addr.sin_addr, listen_port) != NULL) {
        LOG(YELLOW "[tracker]" RESET " announce rejected: peer already registered " YELLOW "port=%d" RESET "\n", listen_port);
        return NULL;
    }

    p = calloc(1, sizeof(*p));
    if (p == NULL) {
        LOG(RED "[tracker]" RESET " announce rejected: memory unavailable for peer registration\n");
        return NULL;
    }

    p->addr = addr;
    p->listen_port = listen_port;

    b = hash_addr_port(addr.sin_addr, listen_port, pt->n_buckets);
    p->next = pt->buckets[b];
    pt->buckets[b] = p;

    char ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));
#ifdef DEBUG
    LOG(GREEN "[tracker]" RESET " peer indexed " YELLOW "peer=%s:%d" RESET " " YELLOW "bucket=%zu" RESET "\n", ip, listen_port, b);
#endif

    return p;
}

// supprimer un peer dans table hashage de peer
void pt_remove(struct peer_table *pt, struct peer_entry *peer) {

  if (pt == NULL || peer == NULL) {
    return;
  }

  size_t b = hash_addr_port(peer->addr.sin_addr, peer->listen_port, pt->n_buckets);

  struct peer_entry *curr = pt->buckets[b];
  struct peer_entry *prev = NULL;

  // cherche peer dans hash table
  while (curr != NULL && curr != peer) {
    prev = curr;
    curr = curr->next;
  }


  if (curr == NULL) {
    LOG(YELLOW "[tracker]" RESET " unindex skipped: peer not found\n");
    return;
  }

  // pas de while directement peer trouve
  if (prev == NULL) {
    pt->buckets[b] = curr->next;
  } else {
    // sinon au milieu
    prev->next = curr->next;
  }

  char ip[INET_ADDRSTRLEN];
  inet_ntop(AF_INET, &peer->addr.sin_addr, ip, sizeof(ip));

#ifdef DEBUG
  LOG(GREEN "[tracker]" RESET " peer removed from index " YELLOW "peer=%s:%d" RESET "\n", ip, peer->listen_port);
#endif

  free_peer_file_refs(peer);
  free(peer);
}



// cherche si un peer possede deja une référence vers un fichier donné.
static struct peer_file_ref **find_file_ref_slot(struct peer_entry *peer, struct file_entry *file) {
    struct peer_file_ref **pp = &peer->files;
    while (*pp != NULL) {
        if ((*pp)->file == file) {
            return pp;
        }
        pp = &(*pp)->next;
    }
    return NULL;
}

// ajoute d'un fichier dans la structure peer, ca peut etre utile dans update et aussi announce
int pt_add_file_ref(struct peer_entry *peer, struct file_entry *file, int is_seeder) {
    
    if (peer == NULL || file == NULL) {
        return -1;
    }

    struct peer_file_ref **slot = find_file_ref_slot(peer, file);
    if (slot != NULL) {
      // sert seulement pour le passage de leech a seeder
        if (is_seeder && !(*slot)->is_seeder) {
            (*slot)->is_seeder = 1;
        }
        return 0;
    }

    struct peer_file_ref *r = malloc(sizeof(*r));
    if (r == NULL) {
        LOG(RED "[tracker]" RESET " peer/file association failed: memory unavailable\n");
        return -1;
    }
    
    r->file = file;
    r->is_seeder = is_seeder;
    r->next = peer->files;
    peer->files = r;
    peer->files_count++;
    return 0;
}

void pt_remove_file_ref(struct peer_entry *peer, struct file_entry *file) {
    struct peer_file_ref **slot;
    struct peer_file_ref *r;

    if (peer == NULL || file == NULL) {
        return;
    }

    slot = find_file_ref_slot(peer, file);
    // deja rien
    if (slot == NULL) {
        return;
    }

    r = *slot;
    *slot = r->next;
    free(r);
    peer->files_count--;
}

// iteration
void pt_for_each_peer(struct peer_table *pt, void (*cb)(struct peer_entry *, void *), void *ctx) {
    if (pt == NULL || cb == NULL) {
        return;
    }

    for (size_t i = 0; i < pt->n_buckets; i++) {
        for (struct peer_entry *p = pt->buckets[i]; p != NULL; p = p->next) {
            cb(p, ctx);
        }
    }
}
