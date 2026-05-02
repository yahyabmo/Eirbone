#ifndef _FILE_TABLE_H_
#define _FILE_TABLE_H_

#include "common.h"
#include <stddef.h>

/* Forward declaration : peer_entry sera défini dans peer_table.h.
 * On utilise un pointeur opaque pour éviter une dépendance circulaire. */
struct peer_entry;


struct file_holder {
    struct peer_entry  *peer;       /* peer possédant ce fichier */
    int                 is_seeder;  /* 1 = seed, 0 = leech */
    struct file_holder *next;
};


struct file_entry {
    char                key[MD5];

    int                 meta_known;
    char                fileName[MAX_FILE_CHAR_NUM];
    unsigned            length;
    unsigned            pieceSize;

    struct file_holder *holders;
    size_t              holders_count;

    struct file_entry  *next;
};

/* ===========================================================================
 * file_table : hashtable à chaînage indexée par clé MD5
 * ===========================================================================
 * Hash = 32 bits extraits des 8 premiers caractères hex de la clé MD5.
 * MD5 étant déjà uniformément distribué, pas besoin de FNV/Murmur.
 *
 * Charge factor visé < 1 : avec 1024 buckets, supporte 1024 fichiers
 * uniques sans collision en moyenne. Largement suffisant pour le projet.
 * ========================================================================== */
struct file_table {
    size_t               n_buckets;
    struct file_entry  **buckets;
};


// Cree une table avec n_buckets buckets
struct file_table *ft_create(size_t n_buckets);

// Libere toute la table
void ft_destroy(struct file_table *ft);

// Cherche une entrée par clé. Retourne NULL si introuvable. Doit être appelé sous le mutex global
struct file_entry *ft_find(struct file_table *ft, const char *key);

/* Indexe un peer comme seeder du fichier (key, fileName, length, pieceSize).
 * - Crée l'entrée si elle n'existe pas, ou met à jour les métadonnées si
 *   elles n'étaient pas encore connues (meta_known passe à 1).
 * - Ajoute un file_holder seeder pointant vers ce peer.
 * - Si le peer est déjà présent comme leecher, on le passe en seeder.
 * Retourne le file_entry concerné, ou NULL si erreur d'allocation. */
struct file_entry *ft_index_seed(struct file_table *ft, struct peer_entry *peer, const char *key, const char *fileName, unsigned length, unsigned pieceSize);

/* Indexe un peer comme leecher de la clé.
 * - Crée l'entrée si elle n'existe pas (meta_known reste 0).
 * - Ajoute un file_holder leecher.
 * - Si le peer est déjà présent (en seed ou leech), no-op.
 * Retourne le file_entry, ou NULL si erreur. */
struct file_entry *ft_index_leech(struct file_table *ft, struct peer_entry *peer, const char *key);

/* Retire un peer d'une entrée fichier. Si le dernier holder part,
 * l'entrée est entièrement libérée et retirée de la table. */
void ft_unindex_peer_from_key(struct file_table *ft, struct peer_entry *peer, const char *key);

/* Itère sur tous les fichiers connus dont meta_known=1.
 * Si name_filter != NULL, ne retourne que ceux dont fileName == name_filter.
 * cb est appelée pour chaque entrée correspondante.
 * Doit être appelé sous le mutex global. */
void ft_for_each_file(struct file_table *ft, const char *name_filter, void (*cb)(const struct file_entry *, void *), void *ctx);

/* Itère sur tous les holders d'une clé donnée.
 * Doit être appelé sous le mutex global. */
void ft_for_each_holder(struct file_table *ft, const char *key, void (*cb)(const struct file_holder *, void *), void *ctx);

#endif /* _FILE_TABLE_H_ */
