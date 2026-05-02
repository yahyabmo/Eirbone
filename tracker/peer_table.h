#ifndef _PEER_TABLE_H_
#define _PEER_TABLE_H_

#include <netinet/in.h>
#include <stddef.h>
#include "file_table.h"

// un fichier détenu par un peer
struct peer_file_ref {
    struct file_entry *file;
    int is_seeder;
    struct peer_file_ref *next;
};

// un peer enregistré chez le tracker
struct peer_entry {
    struct sockaddr_in addr;
    int listen_port;

    struct peer_file_ref *files;
    size_t files_count;

    struct peer_entry *next;
};

// hashtable à chaînage indexée par (addr, listen_port)
struct peer_table {
    size_t                n_buckets;
    struct peer_entry   **buckets;
};

// Crée une table avec n_buckets buckets. NULL si échec
struct peer_table *pt_create(size_t n_buckets);

// Libère toute la table, avec pas de  libèration pour  les file_entry pointées par les peer_file_ref.
void pt_destroy(struct peer_table *pt);

// Cherche un peer par (addr, listen_port). NULL si introuvable.
struct peer_entry *pt_find(struct peer_table *pt, struct in_addr addr, int listen_port);

// Crée une nouvelle peer_entry et l'insère dans la table.
struct peer_entry *pt_insert(struct peer_table *pt, struct sockaddr_in addr, int listen_port);

// Retire un peer de la table et libère sa peer_entry et tous ses peer_file_ref mais pas de liberation des file_entry
void pt_remove(struct peer_table *pt, struct peer_entry *peer);

// Ajoute une référence fichier dans la liste du peer.
int pt_add_file_ref(struct peer_entry *peer, struct file_entry *file, int is_seeder);

// Retire la référence vers cette file_entry de la liste du peer.
void pt_remove_file_ref(struct peer_entry *peer, struct file_entry *file);

// Itère sur tous les peers de la table.
void pt_for_each_peer(struct peer_table *pt, void (*cb)(struct peer_entry *, void *), void *ctx);

#endif /* _PEER_TABLE_H_ */
