#include "protocole.h"
#include "peer_table.h"
#include "file_table.h"
#include "common.h"
#include "tracker.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <pthread.h>

#define REPLY_BUF_SIZE     65536
#define FIXED_PIECE_SIZE   1024

// envoie d'un msg a un peer avec flag MSG_NOSIGNAL
static int send_text(int fd, const char *msg) {
  size_t len = strlen(msg);
  while (len > 0) {
    ssize_t n = send(fd, msg, len, MSG_NOSIGNAL);
    if (n <= 0) {
      return -1;
    }
    msg += n;
    len -= (size_t)n;
  }
  return 0;
}

static void peer_ip_string(struct sockaddr_in addr, char *out, size_t out_size) {
  if (inet_ntop(AF_INET, &addr.sin_addr, out, out_size) == NULL) {
    snprintf(out, out_size, "%s", "<ip-invalide>");
  }
}


static char *escape_protocol_message(const char *msg) {
  size_t len;
  size_t out_cap;
  size_t j = 0;
  char *out;

  if (msg == NULL) {
    msg = "";
  }

  len = strlen(msg);
  out_cap = len * 4 + 1;
  out = malloc(out_cap);
  if (out == NULL) {
    return NULL;
  }

  for (size_t i = 0; i < len; i++) {
    unsigned char c = (unsigned char)msg[i];
    if (c == '\n') {
      out[j++] = '\\';
      out[j++] = 'n';
    } else if (c == '\r') {
      out[j++] = '\\';
      out[j++] = 'r';
    } else if (c == '\t') {
      out[j++] = '\\';
      out[j++] = 't';
    } else if (isprint(c)) {
      out[j++] = (char)c;
    } else {
      snprintf(out + j, out_cap - j, "\\x%02X", c);
      j += 4;
    }
  }
  out[j] = '\0';
  return out;
}

static int send_text_to_peer(int fd, struct sockaddr_in peer_addr, const char *msg) {
  int rc = send_text(fd, msg);
  char ip[INET_ADDRSTRLEN];
  char *escaped = escape_protocol_message(msg);

  peer_ip_string(peer_addr, ip, sizeof(ip));

  if (escaped == NULL) {
    LOG(RED "[tracker]" RESET " message not logged "
        YELLOW "receiver=peer" RESET " "
        YELLOW "peer=%s:%d" RESET " "
        YELLOW "reason=memory_unavailable" RESET "\n",
        ip, ntohs(peer_addr.sin_port));
    return rc;
  }

  if (rc == 0) {
    LOG(BLUE "[tracker]" RESET " message sent "
        YELLOW "receiver=peer" RESET " "
        YELLOW "peer=%s:%d" RESET " "
        BLUE "message=\"%s\"" RESET "\n",
        ip, ntohs(peer_addr.sin_port), escaped);
  } else {
    LOG(RED "[tracker]" RESET " message send failed "
        YELLOW "receiver=peer" RESET " "
        YELLOW "peer=%s:%d" RESET " "
        BLUE "message=\"%s\"" RESET "\n",
        ip, ntohs(peer_addr.sin_port), escaped);
  }

  free(escaped);
  return rc;
}


// Helpers de parsing texte

// enleve les espaces au debut
static char *skip_spaces(char *s) {
  while (*s && isspace((unsigned char)*s)) {
    s++;
  }
  return s;
}

// Vérifie si une chaîne contient seulement des espaces.
static int only_spaces(const char *s) {
  while (*s) {
    if (!isspace((unsigned char)*s)) {
      return 0;
    }
    s++;
  }
  return 1;
}

// Vérifie si une chaîne est un hash MD5 valide : exactement 32 caractères hexadécimaux.
static int is_valid_md5_32(const char *s) {
  if (s == NULL || strlen(s) != 32) {
    return 0;
  }
  for (int i = 0; i < 32; i++) {
    if (!isxdigit((unsigned char)s[i])) {
      return 0;
    }
  }
  return 1;
}


// Extrait le contenu entre [ et ], le copie dans out, puis avance le pointeur après ]. Retourne 0 si succès, -1 si erreur.
// il doit commencer par [
static int extract_bracket_section(char **p, char *out, size_t out_size) {
  char *s = skip_spaces(*p);
  char *open;
  char *close;
  size_t len;

  if (*s != '[') {
    return -1;
  }
  open = s;
  close = strchr(open, ']');
  if (close == NULL) {
    return -1;
  }

  len = (size_t)(close - open - 1);
  if (len >= out_size) {
    return -1;
  }

  memcpy(out, open + 1, len);
  out[len] = '\0';
  *p = close + 1;
  return 0;
}


// Buffers d'écriture (réponses)

// Ajoute une chaîne simple text à la fin du buffer dst.
// dst  : buffer où écrire
// cap  : taille totale du buffer
// off  : position actuelle d’écriture
// text : texte à ajouter
static int append_text(char *dst, size_t cap, size_t *off, const char *text) {
  int n;
  if (*off >= cap) return -1;
  n = snprintf(dst + *off, cap - *off, "%s", text);
  if (n < 0 || (size_t)n >= cap - *off) return -1;
  *off += (size_t)n;
  return 0;
}

// 
static int append_fmt_file(char *dst, size_t cap, size_t *off,
                           const struct file_entry *e, int first) {
  int n;
  if (*off >= cap) return -1;
  n = snprintf(dst + *off, cap - *off,
               "%s%s %u %u %s",
               first ? "" : " ",
               e->fileName, e->length, e->pieceSize, e->key);
  if (n < 0 || (size_t)n >= cap - *off) return -1;
  *off += (size_t)n;
  return 0;
}

static int append_fmt_peer(char *dst, size_t cap, size_t *off,
                           const char *ip, int port, int first) {
  int n;
  if (*off >= cap) return -1;
  n = snprintf(dst + *off, cap - *off,
               "%s%s:%d", first ? "" : " ", ip, port);
  if (n < 0 || (size_t)n >= cap - *off) return -1;
  *off += (size_t)n;
  return 0;
}


// Représentation intermédiaire d'un fichier seed parsé Si le parsing échoue, aucune modification n'a été faite dans les tables → atomicité on ne touche aux tables qu'à la fin (sous mutex)

#define MAX_SEEDS_PER_MSG  64
#define MAX_LEECHES_PER_MSG 64

struct parsed_seed {
  char     fileName[MAX_FILE_CHAR_NUM];
  unsigned length;
  unsigned pieceSize;
  char     key[MD5];
};

struct parsed_announce {
  int                  listen_port;
  struct parsed_seed   seeds[MAX_SEEDS_PER_MSG];
  int                  n_seeds;
  char                 leeches[MAX_LEECHES_PER_MSG][MD5];
  int                  n_leeches;
};

// Parse le contenu entre [ ] de la section seed
static int parse_seed_section(const char *section, struct parsed_announce *out) {
  char local[MAX_BUF];
  char *pos;
  int consumed;

  if (strlen(section) >= sizeof(local)) {
    return -1;
  }
  snprintf(local, sizeof(local), "%s", section);
  pos = skip_spaces(local);

  while (*pos) {
    struct parsed_seed s;
    memset(&s, 0, sizeof(s));

    if (out->n_seeds >= MAX_SEEDS_PER_MSG) {
      return -1;  /* trop de fichiers dans un seul message */
    }

    consumed = 0;
    if (sscanf(pos, "%255s %u %u %32s%n",
               s.fileName, &s.length, &s.pieceSize, s.key, &consumed) != 4) {
      return -1;
    }

    if (strchr(s.fileName, ' ') != NULL) return -1;
    if (s.length == 0)                   return -1;
    if (s.pieceSize != FIXED_PIECE_SIZE)  return -1;
    if (!is_valid_md5_32(s.key))          return -1;

    out->seeds[out->n_seeds++] = s;
    pos = skip_spaces(pos + consumed);
  }
  return 0;
}

// Parse le contenu entre [ ] de la section leech.
static int parse_leech_section(const char *section, struct parsed_announce *out) {
  char local[MAX_BUF];
  char *pos;
  char key[MD5];
  int consumed;

  if (strlen(section) >= sizeof(local)) {
    return -1;
  }
  snprintf(local, sizeof(local), "%s", section);
  pos = skip_spaces(local);

  while (*pos) {
    if (out->n_leeches >= MAX_LEECHES_PER_MSG) {
      return -1;
    }

    consumed = 0;
    if (sscanf(pos, "%32s%n", key, &consumed) != 1) return -1;
    if (!is_valid_md5_32(key))                       return -1;

    snprintf(out->leeches[out->n_leeches], MD5, "%s", key);
    out->n_leeches++;
    pos = skip_spaces(pos + consumed);
  }
  return 0;
}


// Synchronise les fichiers d'un peer avec une liste parsée Utilisé par announce ET update
static void replace_peer_files(struct tracker *t, struct peer_entry *peer, const struct parsed_announce *pa) {
  // 1. Désindexe tous les fichiers actuels 
  while (peer->files != NULL) {
    struct file_entry *f = peer->files->file;
    ft_unindex_peer_from_key(t->files, peer, f->key);
    pt_remove_file_ref(peer, f);
  }

  // 2. Indexe les nouveaux seeds
  for (int i = 0; i < pa->n_seeds; i++) {
    const struct parsed_seed *s = &pa->seeds[i];
    struct file_entry *fe = ft_index_seed(t->files, peer, s->key, s->fileName, s->length, s->pieceSize);
    if (fe != NULL) {
      pt_add_file_ref(peer, fe, 1);
    }
  }

  // 3. Indexe les nouveaux leeches
  for (int i = 0; i < pa->n_leeches; i++) {
    struct file_entry *fe = ft_index_leech(t->files, peer,
                                           pa->leeches[i]);
    if (fe != NULL) {
      pt_add_file_ref(peer, fe, 0);
    }
  }
}



/* ===========================================================================
 * announce listen <Port> seed [ ... ] leech [ ... ]
 * ===========================================================================
 * Premier message du peer. Crée (ou remplace) sa peer_entry et indexe
 * tous ses fichiers.
 * ========================================================================== */
int handleAnnounce(struct tracker *t, int client_fd,
                   struct sockaddr_in client_addr, char *buf) {
    struct parsed_announce pa;
    char seed_section[MAX_BUF];
    char leech_section[MAX_BUF];
    char *p = buf;
    char *endptr = NULL;
    long port_long;
    struct peer_entry *existing;
    struct peer_entry *peer;

    if (t == NULL || buf == NULL) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    memset(&pa, 0, sizeof(pa));

    /* "announce" */
    p = skip_spaces(p);
    if (strncmp(p, "announce", 8) != 0 || !isspace((unsigned char)p[8])) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    p += 8;

    /* "listen <port>" */
    p = skip_spaces(p);
    if (strncmp(p, "listen", 6) != 0 || !isspace((unsigned char)p[6])) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    p += 6;
    p = skip_spaces(p);

    port_long = strtol(p, &endptr, 10);
    if (endptr == p || port_long < 1 || port_long > 65535) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    p = endptr;
    pa.listen_port = (int)port_long;

    /* "seed [ ... ]" */
    p = skip_spaces(p);
    if (strncmp(p, "seed", 4) != 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    p += 4;
    if (extract_bracket_section(&p, seed_section, sizeof(seed_section)) < 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    /* "leech [ ... ]" */
    p = skip_spaces(p);
    if (strncmp(p, "leech", 5) != 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    p += 5;
    if (extract_bracket_section(&p, leech_section, sizeof(leech_section)) < 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    if (!only_spaces(p)) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    /* Parse les contenus des sections */
    if (parse_seed_section(seed_section, &pa) < 0 ||
        parse_leech_section(leech_section, &pa) < 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    /* ----- Section critique : modifie peer_table + file_table ----- */
    pthread_mutex_lock(&g_peers_mutex);

    existing = pt_find(t->peers, client_addr.sin_addr, pa.listen_port);
    if (existing != NULL) {
        /* Réannonce : on désindexe ses anciens fichiers puis on retire le
         * peer pour repartir propre. (On pourrait aussi "réutiliser"
         * l'entrée mais la sémantique remplacement est plus simple.) */
        while (existing->files != NULL) {
            struct file_entry *f = existing->files->file;
            ft_unindex_peer_from_key(t->files, existing, f->key);
            pt_remove_file_ref(existing, f);
        }
        pt_remove(t->peers, existing);
    }

    peer = pt_insert(t->peers, client_addr, pa.listen_port);
    if (peer == NULL) {
        pthread_mutex_unlock(&g_peers_mutex);
        /* Le peer n'a pas (encore) fait announce, possiblement à cause
         * d'une race entre les threads du client. On accepte silencieusement
         * pour ne pas pénaliser le bad_streak — l'update sera réessayé. */
        send_text(client_fd, "ok\n");
        return 1;
    }

    replace_peer_files(t, peer, &pa);

    pthread_mutex_unlock(&g_peers_mutex);
    /* ----- Fin section critique ----- */

    if (send_text_to_peer(client_fd, client_addr, "ok\n") < 0) {
        return 1;
    }
    {
        char ip[INET_ADDRSTRLEN];
        peer_ip_string(client_addr, ip, sizeof(ip));
        LOG(GREEN "[tracker]" RESET " announce processed "
            YELLOW "peer=%s:%d" RESET " "
            YELLOW "listen_port=%d" RESET " "
            YELLOW "seed=%d" RESET " "
            YELLOW "leech=%d" RESET " "
            YELLOW "result=ok" RESET "\n",
            ip, ntohs(client_addr.sin_port), pa.listen_port,
            pa.n_seeds, pa.n_leeches);
    }
    return 0;
}

/* ===========================================================================
 * update seed [ ... ] leech [ ... ]
 * ===========================================================================
 * Mise à jour périodique : remplace la liste seed/leech d'un peer existant.
 * Format des sections : seed [key1 key2 ...] (PAS de length/pieceSize/name
 * car le sujet montre "update seed [Key1 Key2 ...]")
 *
 * IMPORTANT : si on n'a jamais vu un seed avant (en announce), on ne connaît
 * pas ses métadonnées. Dans ce cas, on l'indexe quand même via leech-style
 * (meta_known=0). C'est un cas limite improbable en pratique : un peer fait
 * toujours announce avant update.
 * ========================================================================== */
int handleUpdate(struct tracker *t, int client_fd,
                 struct sockaddr_in client_addr, char *buf) {
    struct parsed_announce pa;
    char seed_section[MAX_BUF];
    char leech_section[MAX_BUF];
    char *p = buf;
    char *pos;
    char key[MD5];
    int consumed;
    struct peer_entry *peer;

    if (t == NULL || buf == NULL) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    memset(&pa, 0, sizeof(pa));

    p = skip_spaces(p);
    if (strncmp(p, "update", 6) != 0 || !isspace((unsigned char)p[6])) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    p += 6;

    /* "seed [ ... ]" : juste des clés ici, pas le format complet d'announce */
    p = skip_spaces(p);
    if (strncmp(p, "seed", 4) != 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    p += 4;
    if (extract_bracket_section(&p, seed_section, sizeof(seed_section)) < 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    /* "leech [ ... ]" */
    p = skip_spaces(p);
    if (strncmp(p, "leech", 5) != 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    p += 5;
    if (extract_bracket_section(&p, leech_section, sizeof(leech_section)) < 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    if (!only_spaces(p)) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    /* Parse seed_section : que des clés. On les met dans pa.leeches en
     * attendant et on retient combien sont seed vs leech. Astuce : on parse
     * "seed" puis "leech" séparément pour distinguer. */
    pos = skip_spaces(seed_section);
    while (*pos) {
        if (pa.n_seeds >= MAX_SEEDS_PER_MSG) {
            send_text_to_peer(client_fd, client_addr, "error bad_format\n");
            return 1;
        }
        consumed = 0;
        if (sscanf(pos, "%32s%n", key, &consumed) != 1 ||
            !is_valid_md5_32(key)) {
            send_text_to_peer(client_fd, client_addr, "error bad_format\n");
            return 1;
        }
        snprintf(pa.seeds[pa.n_seeds].key, MD5, "%s", key);
        /* fileName / length / pieceSize restent vides : update ne les
         * fournit pas. ft_index_seed les remplira si déjà connues. */
        pa.n_seeds++;
        pos = skip_spaces(pos + consumed);
    }

    /* Parse leech_section : pareil */
    if (parse_leech_section(leech_section, &pa) < 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    /* ----- Section critique ----- */
    pthread_mutex_lock(&g_peers_mutex);

    /* Trouve le peer par (IP, listen_port). Mais update ne contient pas
     * le listen_port ! On doit chercher par IP source uniquement.
     * Dans ce projet on suppose un peer par IP (limitation acceptable
     * pour la démo). Si plusieurs peers sur la même IP : on prend le
     * premier trouvé en parcourant la table. */
    peer = NULL;
    for (size_t b = 0; b < t->peers->n_buckets && peer == NULL; b++) {
        for (struct peer_entry *p2 = t->peers->buckets[b];
             p2 != NULL; p2 = p2->next) {
            if (p2->addr.sin_addr.s_addr == client_addr.sin_addr.s_addr) {
                peer = p2;
                break;
            }
        }
    }

    if (peer == NULL) {
        char ip[INET_ADDRSTRLEN];
        pthread_mutex_unlock(&g_peers_mutex);
        peer_ip_string(client_addr, ip, sizeof(ip));
        LOG(YELLOW "[tracker]" RESET " update rejected: peer not announced "
            YELLOW "peer=%s:%d" RESET "\n",
            ip, ntohs(client_addr.sin_port));
        /* Pas un format invalide, mais le peer n'a pas fait announce.
         * On considère ça comme une erreur protocolaire douce. */
        send_text_to_peer(client_fd, client_addr, "error not_announced\n");
        return 0;
    }

    /* Remplace : ft_index_seed sans fileName complet va juste créer
     * l'entrée si absente (meta_known reste 0). Pas de souci si
     * announce avait déjà été fait : meta_known reste 1. */
    {
        /* On ne peut pas réutiliser replace_peer_files tel quel car les
         * seeds parsés ici n'ont pas de fileName/length. On fait inline. */
      for (int i = 0; i < pa.n_seeds; i++) {
        struct parsed_seed *s = &pa.seeds[i];
        /* Si on a déjà des métadonnées (format announce-like), on garde. */
        if (s->fileName[0] != '\0') continue;

        /* Sinon on cherche les métadonnées dans la file_table actuelle. */
        struct file_entry *existing = ft_find(t->files, s->key);
        if (existing != NULL && existing->meta_known) {
            snprintf(s->fileName, sizeof(s->fileName), "%s", existing->fileName);
            s->length = existing->length;
            s->pieceSize = existing->pieceSize;
        }
    }
      
      while (peer->files != NULL) {
        struct file_entry *f = peer->files->file;
        ft_unindex_peer_from_key(t->files, peer, f->key);
        pt_remove_file_ref(peer, f);
      }

      for (int i = 0; i < pa.n_seeds; i++) {
        const struct parsed_seed *s = &pa.seeds[i];
        /* On utilise les métadonnées qu'on a sauvegardées juste avant
         * la désindexation. Si fileName est vide (cas dégénéré : update
         * sans announce préalable), ft_index_seed laisse meta_known=0. */
        unsigned ps = s->pieceSize ? s->pieceSize : FIXED_PIECE_SIZE;
        struct file_entry *fe = ft_index_seed(t->files, peer,
                                              s->key,
                                              s->fileName,
                                              s->length, ps);
        if (fe != NULL) {
          pt_add_file_ref(peer, fe, 1);
        }
      }
        for (int i = 0; i < pa.n_leeches; i++) {
            struct file_entry *fe = ft_index_leech(t->files, peer,
                                                    pa.leeches[i]);
            if (fe != NULL) {
                pt_add_file_ref(peer, fe, 0);
            }
        }
    }

    pthread_mutex_unlock(&g_peers_mutex);
    /* ----- Fin section critique ----- */

    if (send_text_to_peer(client_fd, client_addr, "ok\n") < 0) {
        return 1;
    }
    {
        char ip[INET_ADDRSTRLEN];
        peer_ip_string(client_addr, ip, sizeof(ip));
        LOG(GREEN "[tracker]" RESET " availability updated "
            YELLOW "peer=%s:%d" RESET " "
            YELLOW "seed=%d" RESET " "
            YELLOW "leech=%d" RESET " "
            YELLOW "result=ok" RESET "\n",
            ip, ntohs(client_addr.sin_port), pa.n_seeds, pa.n_leeches);
    }
    return 0;
}

/* ===========================================================================
 * look [ critère1 critère2 ... ]
 * ===========================================================================
 * Critères supportés :
 *   filename=NAME      égalité stricte sur le nom de fichier
 *   filesize=N         égalité sur la taille
 *   filesize>N         taille strictement supérieure
 *   filesize<N         taille strictement inférieure
 *
 * Critères inconnus : ignorés silencieusement (tolérance protocolaire).
 * Critères absents : retourne tous les fichiers connus.
 * ========================================================================== */

enum size_op { SIZE_NONE, SIZE_EQ, SIZE_GT, SIZE_LT };

struct look_filter {
    char         filename[MAX_FILE_CHAR_NUM];  /* "" si pas de filtre */
    enum size_op size_op;
    unsigned     size_value;
};

struct look_collect_ctx {
    char                     *reply;
    size_t                    cap;
    size_t                   *off;
    int                      *first;
    const struct look_filter *flt;
    int                      *results;
    int                       error;
};

static int file_matches_filter(const struct file_entry *e,
                                const struct look_filter *flt) {
    if (flt->filename[0] != '\0' && strcmp(e->fileName, flt->filename) != 0) {
        return 0;
    }
    switch (flt->size_op) {
        case SIZE_EQ: if (e->length != flt->size_value) return 0; break;
        case SIZE_GT: if (e->length <= flt->size_value) return 0; break;
        case SIZE_LT: if (e->length >= flt->size_value) return 0; break;
        case SIZE_NONE: default: break;
    }
    return 1;
}

/* Callback pour ft_for_each_file. */
static void look_collect_cb(const struct file_entry *e, void *ctx_v) {
    struct look_collect_ctx *ctx = ctx_v;
    if (ctx->error) return;
    if (!file_matches_filter(e, ctx->flt)) return;
    if (append_fmt_file(ctx->reply, ctx->cap, ctx->off, e, *ctx->first) < 0) {
        ctx->error = 1;
        return;
    }
    *ctx->first = 0;
    if (ctx->results != NULL) {
        (*ctx->results)++;
    }
}

/* Parse un critère unique. Retourne 0 (OK, peut être ignoré silencieusement),
 * -1 si malformé (ex: "filename=" vide). */
static int parse_one_criterion(const char *crit, struct look_filter *flt) {
    if (strncmp(crit, "filename=", 9) == 0) {
        const char *val = crit + 9;
        if (*val == '\0') return -1;
        snprintf(flt->filename, sizeof(flt->filename), "%s", val);
        return 0;
    }
    if (strncmp(crit, "filesize", 8) == 0) {
        char op = crit[8];
        const char *val;
        char *endp;
        unsigned long n;
        enum size_op so;

        if      (op == '=') so = SIZE_EQ;
        else if (op == '>') so = SIZE_GT;
        else if (op == '<') so = SIZE_LT;
        else return 0;  /* opérateur inconnu : ignore silencieusement */

        val = crit + 9;
        if (*val == '\0') return -1;
        n = strtoul(val, &endp, 10);
        if (endp == val || *endp != '\0') return -1;
        flt->size_op = so;
        flt->size_value = (unsigned)n;
        return 0;
    }
    /* Critère inconnu : ignore silencieusement. */
    return 0;
}

int handleLook(struct tracker *t, int client_fd,
               struct sockaddr_in client_addr, char *buf) {
    struct look_filter flt;
    char criteria[MAX_BUF];
    char reply[REPLY_BUF_SIZE];
    char *p = buf;
    char *pos;
    char *tok;
    char *saveptr;
    size_t off = 0;
    int first = 1;
    int results = 0;

    if (t == NULL || buf == NULL) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    memset(&flt, 0, sizeof(flt));

    p = skip_spaces(p);
    if (strncmp(p, "look", 4) != 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    p += 4;

    if (extract_bracket_section(&p, criteria, sizeof(criteria)) < 0) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    if (!only_spaces(p)) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    /* Parse les critères séparés par des espaces. */
    pos = skip_spaces(criteria);
    if (*pos != '\0') {
        tok = strtok_r(criteria, " \t", &saveptr);
        while (tok != NULL) {
            if (parse_one_criterion(tok, &flt) < 0) {
                send_text_to_peer(client_fd, client_addr, "error bad_format\n");
                return 1;
            }
            tok = strtok_r(NULL, " \t", &saveptr);
        }
    }

    if (append_text(reply, sizeof(reply), &off, "list [") < 0) {
        send_text_to_peer(client_fd, client_addr, "error internal\n");
        return 1;
    }

    /* ----- Section critique : lecture de file_table ----- */
    {
        struct look_collect_ctx ctx = {
            .reply = reply, .cap = sizeof(reply), .off = &off,
            .first = &first, .flt = &flt, .results = &results, .error = 0,
        };
        pthread_mutex_lock(&g_peers_mutex);
        ft_for_each_file(t->files, NULL, look_collect_cb, &ctx);
        pthread_mutex_unlock(&g_peers_mutex);
        if (ctx.error) {
            send_text_to_peer(client_fd, client_addr, "error internal\n");
            return 1;
        }
    }
    /* ----- Fin section critique ----- */

    if (append_text(reply, sizeof(reply), &off, "]\n") < 0) {
        send_text_to_peer(client_fd, client_addr, "error internal\n");
        return 1;
    }
    if (send_text_to_peer(client_fd, client_addr, reply) < 0) {
        return 1;
    }
    {
        char ip[INET_ADDRSTRLEN];
        peer_ip_string(client_addr, ip, sizeof(ip));
        LOG(GREEN "[tracker]" RESET " lookup completed "
            YELLOW "peer=%s:%d" RESET " "
            YELLOW "results=%d" RESET " "
            YELLOW "response=list" RESET "\n",
            ip, ntohs(client_addr.sin_port), results);
    }
    return 0;
}

/* ===========================================================================
 * getfile <Key>
 * ===========================================================================
 * Lookup O(1) sur la file_table → liste des holders → format "ip:port".
 * ========================================================================== */

struct getfile_ctx {
    char    *reply;
    size_t   cap;
    size_t  *off;
    int     *first;
    int     *peers_count;
    int      error;
};

static void getfile_collect_cb(const struct file_holder *h, void *ctx_v) {
    struct getfile_ctx *ctx = ctx_v;
    char ip[INET_ADDRSTRLEN];

    if (ctx->error) return;

    if (inet_ntop(AF_INET, &h->peer->addr.sin_addr, ip, sizeof(ip)) == NULL) {
        ctx->error = 1;
        return;
    }
    if (append_fmt_peer(ctx->reply, ctx->cap, ctx->off,
                        ip, h->peer->listen_port, *ctx->first) < 0) {
        ctx->error = 1;
        return;
    }
    *ctx->first = 0;
    if (ctx->peers_count != NULL) {
        (*ctx->peers_count)++;
    }
}

int handleGetFile(struct tracker *t, int client_fd,
                  struct sockaddr_in client_addr, char *buf) {
    char *p = buf;
    char  key[MD5];
    char  reply[REPLY_BUF_SIZE];
    size_t off = 0;
    int    first = 1;
    int    peers_count = 0;

    if (t == NULL || buf == NULL) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    p = skip_spaces(p);
    if (strncmp(p, "getfile", 7) != 0 || !isspace((unsigned char)p[7])) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    p += 7;
    p = skip_spaces(p);

    if (sscanf(p, "%32s", key) != 1 || !is_valid_md5_32(key)) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }
    if (!only_spaces(p + strlen(key))) {
        send_text_to_peer(client_fd, client_addr, "error bad_format\n");
        return 1;
    }

    if (append_text(reply, sizeof(reply), &off, "peers ") < 0 ||
        append_text(reply, sizeof(reply), &off, key) < 0 ||
        append_text(reply, sizeof(reply), &off, " [") < 0) {
        send_text_to_peer(client_fd, client_addr, "error internal\n");
        return 1;
    }

    /* ----- Section critique : lookup O(1) + parcours holders ----- */
    {
        struct getfile_ctx ctx = {
            .reply = reply, .cap = sizeof(reply), .off = &off,
            .first = &first, .peers_count = &peers_count, .error = 0,
        };
        pthread_mutex_lock(&g_peers_mutex);
        ft_for_each_holder(t->files, key, getfile_collect_cb, &ctx);
        pthread_mutex_unlock(&g_peers_mutex);
        if (ctx.error) {
            send_text_to_peer(client_fd, client_addr, "error internal\n");
            return 1;
        }
    }
    /* ----- Fin section critique ----- */

    if (append_text(reply, sizeof(reply), &off, "]\n") < 0) {
        send_text_to_peer(client_fd, client_addr, "error internal\n");
        return 1;
    }
    if (send_text_to_peer(client_fd, client_addr, reply) < 0) {
        return 1;
    }
    {
        char ip[INET_ADDRSTRLEN];
        peer_ip_string(client_addr, ip, sizeof(ip));
        LOG(GREEN "[tracker]" RESET " peers response built "
            YELLOW "peer=%s:%d" RESET " "
            YELLOW "key=%.8s..." RESET " "
            YELLOW "pairs=%d" RESET "\n",
            ip, ntohs(client_addr.sin_port), key, peers_count);
    }
    return 0;
}

struct peer_entry *protocole_lookup_peer_by_addr(struct tracker *t,
                                                  struct in_addr addr) {
    if (t == NULL || t->peers == NULL) return NULL;

    for (size_t b = 0; b < t->peers->n_buckets; b++) {
        for (struct peer_entry *p = t->peers->buckets[b];
             p != NULL; p = p->next) {
            if (p->addr.sin_addr.s_addr == addr.s_addr) {
                return p;
            }
        }
    }
    return NULL;
} 
