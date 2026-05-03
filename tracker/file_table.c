#include "file_table.h"
#include "common.h"      /* MD5, MAX_FILE_CHAR_NUM, LOG, couleurs */

#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

static size_t hash_md5_key(const char *key, size_t n_buckets) {
    unsigned int h = 0;
    for (int i = 0; i < 8; i++) {
        char c = key[i];
        unsigned int d;
        if (c >= '0' && c <= '9')
          d = (unsigned int)(c - '0');
        else if (c >= 'a' && c <= 'f')
          d = (unsigned int)(c - 'a' + 10);
        else if (c >= 'A' && c <= 'F')
          d = (unsigned int)(c - 'A' + 10);
        else
          d = 0;
        h = (h << 4) | d;
    }
    return (size_t)h % n_buckets;
}


// Création destruction

struct file_table *ft_create(size_t n_buckets) {
    struct file_table *ft;

    if (n_buckets == 0) {
        return NULL;
    }

    ft = malloc(sizeof(*ft));
    if (ft == NULL) {
        LOG(RED "[tracker]" RESET " file index unavailable: memory unavailable\n");
        return NULL;
    }

    ft->n_buckets = n_buckets;
    ft->buckets = calloc(n_buckets, sizeof(*ft->buckets));
    if (ft->buckets == NULL) {
        LOG(RED "[tracker]" RESET " file index unavailable: memory unavailable\n");
        free(ft);
        return NULL;
    }
#ifdef DEBUG
    LOG(GREEN "[tracker]" RESET " file index initialized " YELLOW "buckets=%zu" RESET "\n", n_buckets);
#endif
    return ft;
}

// on free les holder associe et aussi file/entry lui meme
static void free_entry(struct file_entry *e) {
    struct file_holder *h = e->holders;
    while (h != NULL) {
        struct file_holder *next = h->next;
        free(h);
        h = next;
    }
    free(e);
}

// file_table
void ft_destroy(struct file_table *ft) {
    if (ft == NULL) {
        return;
    }

    for (size_t i = 0; i < ft->n_buckets; i++) {
        struct file_entry *e = ft->buckets[i];
        while (e != NULL) {
            struct file_entry *next = e->next;
            free_entry(e);
            e = next;
        }
    }
    free(ft->buckets);
    free(ft);

#ifdef DEBUG
    LOG(GREEN "[tracker]" RESET " file index destroyed\n");
#endif
}

// pour Lookup
struct file_entry *ft_find(struct file_table *ft, const char *key) {
    size_t b;
    struct file_entry *e;

    if (ft == NULL || key == NULL) {
        return NULL;
    }

    // index
    b = hash_md5_key(key, ft->n_buckets);
    // cas collision
    for (e = ft->buckets[b]; e != NULL; e = e->next) {
        if (strcmp(e->key, key) == 0) {
            return e;
        }
    }
    return NULL;
}

/* Cherche le file_holder pour ce peer dans la liste de l'entrée.
 * Retourne le pointeur vers le pointeur (pour faciliter la suppression),
 * ou NULL si non trouvé. */
static struct file_holder **find_holder_slot(struct file_entry *e, struct peer_entry *peer) {
    struct file_holder **pp = &e->holders;
    while (*pp != NULL) {
        if ((*pp)->peer == peer) {
            return pp;
        }
        pp = &(*pp)->next;
    }
    return NULL;
}

/* Crée une entrée fichier vide (meta_known=0) et l'insère dans le bon bucket. */
static struct file_entry *create_entry(struct file_table *ft, const char *key) {
    struct file_entry *e = calloc(1, sizeof(*e));
    if (e == NULL) {
        return NULL;
    }
    snprintf(e->key, sizeof(e->key), "%s", key);

    size_t b = hash_md5_key(key, ft->n_buckets);
    e->next = ft->buckets[b];
    ft->buckets[b] = e;
    return e;
}

/* ===========================================================================
 * Indexation seed
 * ========================================================================== */

struct file_entry *ft_index_seed(struct file_table *ft, struct peer_entry *peer, const char *key, const char *fileName, unsigned length, unsigned pieceSize) {
    struct file_entry *e;
    struct file_holder **slot;
    struct file_holder *h;

    if (ft == NULL || peer == NULL || key == NULL || fileName == NULL) {
        return NULL;
    }

    /* Récupère ou crée l'entrée. */
    e = ft_find(ft, key);
    if (e == NULL) {
        e = create_entry(ft, key);
        if (e == NULL) {
            LOG(RED "[tracker]" RESET " file not indexed: memory unavailable " YELLOW "key=%.8s..." RESET "\n", key);
            return NULL;
        }
    }

    
    if (!e->meta_known && fileName != NULL && fileName[0] != '\0') {
      e->meta_known = 1;
      snprintf(e->fileName, sizeof(e->fileName), "%s", fileName);
      e->length = length;
      e->pieceSize = pieceSize;
    }

    /* Le peer est-il déjà holder ? Si oui, on s'assure juste qu'il est seeder. */
    slot = find_holder_slot(e, peer);
    if (slot != NULL) {
        (*slot)->is_seeder = 1;
        return e;
    }

    /* Sinon on l'ajoute en tête de liste. */
    h = malloc(sizeof(*h));
    if (h == NULL) {
        LOG(RED "[tracker]" RESET " peer not associated with file: memory unavailable " YELLOW "key=%.8s..." RESET "\n", key);
        /* Si l'entrée vient d'être créée et est vide, on la nettoie. */
        if (e->holders == NULL && !e->meta_known) {
            /* cas impossible ici car meta_known vient d'être mis à 1,
             * mais on reste défensif */
        }
        return NULL;
    }
    h->peer = peer;
    h->is_seeder = 1;
    h->next = e->holders;
    e->holders = h;
    e->holders_count++;

    return e;
}

/* ===========================================================================
 * Indexation leech
 * ========================================================================== */

struct file_entry *ft_index_leech(struct file_table *ft, struct peer_entry *peer, const char *key) {
    struct file_entry *e;
    struct file_holder **slot;
    struct file_holder *h;

    if (ft == NULL || peer == NULL || key == NULL) {
        return NULL;
    }

    e = ft_find(ft, key);
    if (e == NULL) {
        e = create_entry(ft, key);
        if (e == NULL) {
            LOG(RED "[tracker]" RESET " download not indexed: memory unavailable " YELLOW "key=%.8s..." RESET "\n", key);
            return NULL;
        }
        /* meta_known reste 0 : on ne sait pas le nom/taille */
    }

    /* Déjà holder ? On ne change pas son statut s'il est déjà seeder. */
    slot = find_holder_slot(e, peer);
    if (slot != NULL) {
        return e;
    }

    h = malloc(sizeof(*h));
    if (h == NULL) {
        LOG(RED "[tracker]" RESET " peer not associated with download: memory unavailable " YELLOW "key=%.8s..." RESET "\n", key);
        return NULL;
    }
    h->peer = peer;
    h->is_seeder = 0;
    h->next = e->holders;
    e->holders = h;
    e->holders_count++;

    return e;
}

/* ===========================================================================
 * Désindexation
 * ========================================================================== */

void ft_unindex_peer_from_key(struct file_table *ft, struct peer_entry *peer, const char *key) {
    struct file_entry *e;
    struct file_entry **prev_in_bucket;
    struct file_holder **slot;
    struct file_holder *h;
    size_t b;

    if (ft == NULL || peer == NULL || key == NULL) {
        return;
    }

    e = ft_find(ft, key);
    if (e == NULL) {
        return;
    }

    slot = find_holder_slot(e, peer);
    if (slot == NULL) {
        return;
    }

    /* Retire le holder de la liste. */
    h = *slot;
    *slot = h->next;
    free(h);
    e->holders_count--;

    /* Si plus aucun holder, on libère l'entrée et on la retire du bucket. */
    if (e->holders_count == 0) {
        b = hash_md5_key(key, ft->n_buckets);
        prev_in_bucket = &ft->buckets[b];
        while (*prev_in_bucket != NULL && *prev_in_bucket != e) {
            prev_in_bucket = &(*prev_in_bucket)->next;
        }
        if (*prev_in_bucket == e) {
            *prev_in_bucket = e->next;
        }
        free_entry(e);
    }
}

/* ===========================================================================
 * Itération
 * ========================================================================== */

void ft_for_each_file(struct file_table *ft, const char *name_filter, void (*cb)(const struct file_entry *, void *), void *ctx) {
    if (ft == NULL || cb == NULL) {
        return;
    }

    for (size_t i = 0; i < ft->n_buckets; i++) {
        for (struct file_entry *e = ft->buckets[i]; e != NULL; e = e->next) {
            if (!e->meta_known) {
                continue;  /* exclu de look : pas de fileName fiable */
            }
            if (name_filter != NULL && strcmp(e->fileName, name_filter) != 0) {
                continue;
            }
            cb(e, ctx);
        }
    }
}

void ft_for_each_holder(struct file_table *ft, const char *key, void (*cb)(const struct file_holder *, void *), void *ctx) {
    struct file_entry *e;

    if (ft == NULL || key == NULL || cb == NULL) {
        return;
    }

    e = ft_find(ft, key);
    if (e == NULL) {
        return;
    }

    for (struct file_holder *h = e->holders; h != NULL; h = h->next) {
        cb(h, ctx);
    }
}
