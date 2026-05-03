#include "thpool.h"
#include "tracker.h"
#include "protocole.h"
#include "peer_table.h"
#include "file_table.h"
#include "config.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define PEER_TABLE_BUCKETS  256   /* hashtable peers : ≤ 90 peers, factor < 0.4 */
#define FILE_TABLE_BUCKETS  1024  /* hashtable files : marge confortable */


#define MAX_PEERS       90
#define N_THREADS       10
#define PEER_INBUF      8192
#define POLL_TIMEOUT_MS 1000
#define DEFAULT_PORT    12345
#define DEFAULT_IP      "127.0.0.1"

int verbose = 0;

#define VLOG(...) LOG(__VA_ARGS__)

typedef struct peer_state {
    int fd;
    struct sockaddr_in addr;

    char inbuf[PEER_INBUF];
    size_t in_len;

    int bad_streak;
    int closing;
    int refs;

    /* Référence vers la peer_entry métier dans peer_table.
     * - NULL avant le premier announce.
     * - Assignée par le dispatcher après un announce réussi.
     * - Permet la désindexation O(1) à la déconnexion. */
    struct peer_entry *peer;

    pthread_mutex_t lock;
} peer_state_t;

typedef struct {
  peer_state_t *peer;
  int reply_fd;
  char *line;
} tracker_task_t;

// volatile: empeche compilateur de la mettre en cach, et verifie a chaque fois
static volatile sig_atomic_t g_stop = 0;
static int g_listen_fd = -1;
static thpool_t *g_pool = NULL;
static struct tracker g_tracker;
// t->peers
pthread_mutex_t g_peers_mutex = PTHREAD_MUTEX_INITIALIZER;

static void process_task(void *arg);

static void addr_to_str(const struct sockaddr_in *addr, char *buf, size_t bufsz) {
  inet_ntop(AF_INET, &addr->sin_addr, buf, bufsz);
}

static void copy_command_name(const char *line, char *out, size_t out_sz) {
  size_t i = 0;

  if (out_sz == 0) {
    return;
  }

  while (*line && isspace((unsigned char)*line)) {
    line++;
  }
  while (line[i] && !isspace((unsigned char)line[i]) && i + 1 < out_sz) {
    out[i] = line[i];
    i++;
  }
  out[i] = '\0';

  if (out[0] == '\0') {
    snprintf(out, out_sz, "%s", "<vide>");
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

static void log_protocol_inbound(const struct sockaddr_in *addr, const char *msg) {
  char ip[INET_ADDRSTRLEN];
  char *escaped = escape_protocol_message(msg);

  addr_to_str(addr, ip, sizeof(ip));
  if (escaped == NULL) {
    VLOG(RED "[peer]" RESET " message not logged "
       YELLOW "receiver=tracker" RESET " "
       YELLOW "peer=%s:%d" RESET " "
       YELLOW "reason=memory_unavailable" RESET "\n",
       ip, ntohs(addr->sin_port));
    return;
  }

  VLOG(BLUE "[peer]" RESET " message sent "
       YELLOW "receiver=tracker" RESET " "
       YELLOW "peer=%s:%d" RESET " "
       BLUE "message=\"%s\"" RESET "\n",
       ip, ntohs(addr->sin_port), escaped);

  free(escaped);
}


static void log_peer_event(const char *event,
                           const struct sockaddr_in *addr,
                           int fd,
                           int connected_peers) {
  char ip[INET_ADDRSTRLEN];
  addr_to_str(addr, ip, sizeof(ip));
  VLOG(GREEN "[tracker]" RESET " %s "
       YELLOW "peer=%s:%d" RESET " "
       YELLOW "fd=%d" RESET " "
       YELLOW "connected_peers=%d" RESET "\n",
       event, ip, ntohs(addr->sin_port), fd, connected_peers);
}


static void log_peer_snapshot(const char *tag, peer_state_t *c) {
#ifdef DEBUG
  char ip[INET_ADDRSTRLEN];
  int bad_streak, closing, refs;
  size_t in_len;

  pthread_mutex_lock(&c->lock);
  bad_streak = c->bad_streak;
  closing = c->closing;
  refs = c->refs;
  in_len = c->in_len;
  pthread_mutex_unlock(&c->lock);

  addr_to_str(&c->addr, ip, sizeof(ip));
  VLOG(GREEN "%s" RESET
       " " YELLOW "peer=%s:%d" RESET
       " " YELLOW "fd=%d" RESET
       " " YELLOW "in_len=%zu" RESET
       " " YELLOW "bad_streak=%d" RESET
       " " YELLOW "closing=%d" RESET
       " " YELLOW "refs=%d" RESET "\n",
       tag, ip, ntohs(c->addr.sin_port), c->fd,
       in_len, bad_streak, closing, refs);
#else
  (void)tag;
  (void)c;
#endif
}


// handle request
/* ===========================================================================
 * Dispatcher : route une ligne de requête vers le bon handler
 * ===========================================================================
 * Codes de retour :
 *   0 : succès (handler OK)
 *   1 : malformé (parsing handler échoué) → caller incrémente bad_streak
 *   2 : commande inconnue ou non implémentée → caller NE TOUCHE PAS au streak
 *       (sujet : "ignorer silencieusement les commandes non implémentées")
 *
 * Cette distinction corrige le bug de la version précédente où les commandes
 * inconnues incrémentaient le streak et fermaient la connexion à 3 erreurs.
 * ========================================================================== */
static int tracker_handle_request_line(int peer_fd,
                                        struct sockaddr_in peer_addr,
                                        char *line) {
    char *cmd = line;

    if (cmd == NULL) {
        VLOG(RED "[tracker]" RESET " invalid request: missing line\n");
        return 1;
    }

    while (*cmd && isspace((unsigned char)*cmd)) cmd++;
    if (*cmd == '\0') {
        VLOG(RED "[tracker]" RESET " invalid request: empty message\n");
        return 1;
    }


    if (strncmp(cmd, "announce", 8) == 0 &&
        (cmd[8] == '\0' || isspace((unsigned char)cmd[8]))) {
        return handleAnnounce(&g_tracker, peer_fd, peer_addr, cmd);
    }
    if (strncmp(cmd, "look", 4) == 0 &&
        (cmd[4] == '\0' || isspace((unsigned char)cmd[4]) || cmd[4] == '[')) {
        return handleLook(&g_tracker, peer_fd, peer_addr, cmd);
    }
    if (strncmp(cmd, "getfile", 7) == 0 &&
        (cmd[7] == '\0' || isspace((unsigned char)cmd[7]))) {
        return handleGetFile(&g_tracker, peer_fd, peer_addr, cmd);
    }
    if (strncmp(cmd, "update", 6) == 0 &&
        (cmd[6] == '\0' || isspace((unsigned char)cmd[6]))) {
        return handleUpdate(&g_tracker, peer_fd, peer_addr, cmd);
    }

    /* Commande inconnue : code 2, NE COMPTE PAS comme erreur de format
     * (sujet : "ignorer silencieusement les commandes non implémentées
     *  sans altérer le fonctionnement de base"). */
    {
        char ip[INET_ADDRSTRLEN];
        char command[32];
        addr_to_str(&peer_addr, ip, sizeof(ip));
        copy_command_name(cmd, command, sizeof(command));
        VLOG(YELLOW "[tracker]" RESET " command ignored "
             YELLOW "peer=%s:%d" RESET " "
             YELLOW "command=%s" RESET "\n",
             ip, ntohs(peer_addr.sin_port), command);
    }
    return 2;
}


static void on_signal(int sig) {
  VLOG(YELLOW "[tracker]" RESET " stop requested " YELLOW "signal=%d" RESET "\n", sig);
  g_stop = 1;
}

// met le fd en mode non blockant, cela evite qu'un appel system block comme recv
static int set_nonblocking(int fd) {
  int flags;

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " set_nonblocking start " YELLOW "fd=%d" RESET "\n", fd);
#endif

  // return les flags de fd(ex: O_NONBLOCK)
  flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0) {
    VLOG(RED "[tracker]" RESET " set_nonblocking F_GETFL failed " YELLOW "fd=%d" RESET " " YELLOW "errno=%d" RESET "\n", fd, errno);
    return -1;
  }

  if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
    VLOG(RED "[tracker]" RESET " set_nonblocking F_SETFL failed " YELLOW "fd=%d" RESET " " YELLOW "errno=%d" RESET "\n", fd, errno);
    return -1;
  }

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " set_nonblocking success " YELLOW "fd=%d" RESET " " YELLOW "old_flags=%d" RESET " " YELLOW "new_flags=%d" RESET "\n", fd, flags, flags | O_NONBLOCK);
#endif

  return 0;
}

static void peer_ref(peer_state_t *c) {
  pthread_mutex_lock(&c->lock);
  c->refs++;
#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " peer_ref " YELLOW "fd=%d" RESET " " YELLOW "refs=%d" RESET "\n", c->fd, c->refs);
#endif
  pthread_mutex_unlock(&c->lock);
}

// decremente refs, et quand refs=0 alors free(c
static void peer_unref(peer_state_t *c) {
  int do_free = 0;
  int refs_after = 0;

  pthread_mutex_lock(&c->lock);
  c->refs--;
  refs_after = c->refs;
  if (c->refs == 0) {
    do_free = 1;
  }
  pthread_mutex_unlock(&c->lock);

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " peer_unref " YELLOW "fd=%d" RESET " " YELLOW "refs=%d" RESET  " " YELLOW "do_free=%d" RESET "\n", c->fd, refs_after, do_free);
#else
  (void)refs_after;
#endif

  if (do_free) {
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " peer_unref destroy peer_state " YELLOW "fd=%d" RESET "\n", c->fd);
#endif
    pthread_mutex_destroy(&c->lock);
    free(c);
  }
}

static peer_state_t *peer_create(int fd, struct sockaddr_in addr) {
  peer_state_t *c = malloc( sizeof(*c));
  if (c == NULL) {
    VLOG(RED "[tracker]" RESET " peer_create malloc failed " YELLOW "fd=%d" RESET "\n", fd);
    return NULL;
  }

  c->fd = fd;
  c->addr = addr;
  c->in_len = 0;
  c->bad_streak = 0;
  c->closing = 0;
  c->refs = 1;
  c->peer = NULL;

  if (pthread_mutex_init(&c->lock, NULL) != 0) {
    VLOG(RED "[tracker]" RESET " peer_create mutex init failed " YELLOW "fd=%d" RESET "\n", fd);
    free(c);
    return NULL;
  }

  log_peer_snapshot("[tracker] peer_create success", c);
  return c;
}

static void peer_mark_close(peer_state_t *c) {
  pthread_mutex_lock(&c->lock);
  c->closing = 1;
  pthread_mutex_unlock(&c->lock);

  log_peer_snapshot("[tracker] peer_mark_close", c);
}

static int peer_should_close(peer_state_t *c) {
  int r;

  pthread_mutex_lock(&c->lock);
  r = c->closing;
  pthread_mutex_unlock(&c->lock);

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " peer_should_close " YELLOW "fd=%d" RESET " " YELLOW "closing=%d" RESET "\n", c->fd, r);
#endif

  return r;
}

static void peer_on_valid_message(peer_state_t *c) {
  pthread_mutex_lock(&c->lock);
  c->bad_streak = 0;
  pthread_mutex_unlock(&c->lock);

  log_peer_snapshot("[tracker] peer_on_valid_message reset streak", c);
}

static void peer_on_malformed_message(peer_state_t *c) {
  int streak;
  int closing;

  pthread_mutex_lock(&c->lock);
  c->bad_streak++;
  if (c->bad_streak >= 3) {
    c->closing = 1;
  }
  streak = c->bad_streak;
  closing = c->closing;
  pthread_mutex_unlock(&c->lock);

  {
    char ip[INET_ADDRSTRLEN];
    addr_to_str(&c->addr, ip, sizeof(ip));
    VLOG(RED "[tracker]" RESET " malformed message "
         YELLOW "peer=%s:%d" RESET " "
         YELLOW "errors=%d/3" RESET " "
         YELLOW "closing=%s" RESET "\n",
         ip, ntohs(c->addr.sin_port), streak, closing ? "yes" : "no");
  }
}


/* ===========================================================================
 * Déconnexion d'un peer : désindexe ses fichiers puis retire la peer_entry
 * ===========================================================================
 * - Si c->peer == NULL : le peer n'a jamais fait announce, rien à désindexer.
 * - Sinon : pour chaque fichier que possédait le peer, on appelle
 *   ft_unindex_peer_from_key (qui libère l'entrée file_entry si dernier
 *   holder), puis pt_remove qui libère la peer_entry et ses peer_file_ref.
 * ========================================================================== */
static void unregister_peer_for_state(peer_state_t *c) {
    struct peer_entry *p;

    pthread_mutex_lock(&g_peers_mutex);

    p = c->peer;
    if (p != NULL) {
        /* Désindexe tous les fichiers du peer dans file_table. */
        while (p->files != NULL) {
            struct file_entry *f = p->files->file;
            ft_unindex_peer_from_key(g_tracker.files, p, f->key);
            pt_remove_file_ref(p, f);
        }
        /* Retire la peer_entry de peer_table (libère mémoire). */
        pt_remove(g_tracker.peers, p);
        c->peer = NULL;
    }

    pthread_mutex_unlock(&g_peers_mutex);
}

static void close_slot(struct pollfd *fds, peer_state_t **peers, int *n_fds, int i) {
  char ip[INET_ADDRSTRLEN];
  int port = ntohs(peers[i]->addr.sin_port);
  int closing_fd = fds[i].fd;
  int remaining_peers = *n_fds - 2;
  if (remaining_peers < 0) {
    remaining_peers = 0;
  }

  addr_to_str(&peers[i]->addr, ip, sizeof(ip));

  unregister_peer_for_state(peers[i]);

  close(fds[i].fd);
  peer_unref(peers[i]);

  if (i != *n_fds - 1) {
    fds[i] = fds[*n_fds - 1];
    peers[i] = peers[*n_fds - 1];
  }

  (*n_fds)--;
  VLOG(YELLOW "[tracker]" RESET " peer disconnected "
       YELLOW "peer=%s:%d" RESET " "
       YELLOW "fd=%d" RESET " "
       YELLOW "connected_peers=%d" RESET "\n",
       ip, port, closing_fd, remaining_peers);
}

static int submit_owned_line_now(thpool_t *pool, peer_state_t *peer, char *owned_line) {
  tracker_task_t *t = calloc(1, sizeof(*t));
  if (t == NULL) {
    VLOG(RED "[tracker]" RESET " cannot process request: memory unavailable\n");
    free(owned_line);
    return -1;
  }

  t->reply_fd = dup(peer->fd);
  if (t->reply_fd < 0) {
    VLOG(RED "[tracker]" RESET " cannot prepare response " YELLOW "fd=%d" RESET " " YELLOW "errno=%d" RESET "\n", peer->fd, errno);
    free(owned_line);
    free(t);
    return -1;
  }

  t->line = owned_line;
  t->peer = peer;

  {
    char ip[INET_ADDRSTRLEN];
    char command[32];
    addr_to_str(&peer->addr, ip, sizeof(ip));
    copy_command_name(t->line, command, sizeof(command));
    VLOG(GREEN "[tracker]" RESET " request queued "
         YELLOW "peer=%s:%d" RESET " "
         YELLOW "command=%s" RESET "\n",
         ip, ntohs(peer->addr.sin_port), command);
  }

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " submit_owned_line_now prepare task " YELLOW "peer_fd=%d" RESET " " YELLOW "reply_fd=%d" RESET " " YELLOW "line='%s'" RESET "\n", peer->fd, t->reply_fd, t->line);
#endif

  peer_ref(peer);

  if (thpool_submit(pool, process_task, t) < 0) {
    VLOG(RED "[tracker]" RESET " request not processed: worker queue unavailable " YELLOW "fd=%d" RESET "\n", peer->fd);
    close(t->reply_fd);
    free(t->line);
    peer_unref(peer);
    free(t);
    return -1;
  }

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " submit_owned_line_now submitted " YELLOW "peer_fd=%d" RESET " " YELLOW "reply_fd=%d" RESET "\n", peer->fd, t->reply_fd);
#endif

  return 0;
}

// void *arg pour thpool_submit
/* ===========================================================================
 * process_task : exécuté par un thread du pool pour une ligne de requête
 * ===========================================================================
 * Conventions de codes de retour : voir tracker_handle_request_line.
 *
 * Effet de bord : si la requête était un announce qui a réussi, on
 * récupère le peer_entry correspondant et on l'attache au peer_state
 * (c->peer). Cela permet la désindexation O(1) à la déconnexion sans
 * recherche par IP.
 * ========================================================================== */
static void process_task(void *arg) {
    tracker_task_t *t = (tracker_task_t *)arg;
    int rc;
    int is_announce;

    /* On regarde si c'est un announce avant exécution (la ligne sera
     * inchangée par le handler). */
    {
        char *p = t->line;
        while (*p && isspace((unsigned char)*p)) p++;
        is_announce = (strncmp(p, "announce", 8) == 0 &&
                       (p[8] == '\0' || isspace((unsigned char)p[8])));
    }

    rc = tracker_handle_request_line(t->reply_fd, t->peer->addr, t->line);

    /* Mise à jour du streak selon le code de retour. */
    if (rc == 0) {
        peer_on_valid_message(t->peer);

        /* Si c'était un announce réussi et qu'on n'avait pas encore attaché
         * la peer_entry métier, on le fait maintenant pour permettre la
         * désindexation O(1) à la déconnexion. */
        if (is_announce) {
            pthread_mutex_lock(&g_peers_mutex);
            pthread_mutex_lock(&t->peer->lock);
            if (t->peer->peer == NULL) {
                t->peer->peer = protocole_lookup_peer_by_addr(
                    &g_tracker, t->peer->addr.sin_addr);
            }
            pthread_mutex_unlock(&t->peer->lock);
            pthread_mutex_unlock(&g_peers_mutex);
        }
    } else if (rc == 1) {
        peer_on_malformed_message(t->peer);
    }
    /* rc == 2 : commande inconnue, pas de modification du streak */

    close(t->reply_fd);
    free(t->line);
    peer_unref(t->peer);
    free(t);
}

static int handle_peer_read(thpool_t *pool, struct pollfd *fds, peer_state_t **peers, int *n_fds, int i) {
  char tmp[1024];
  peer_state_t *c = peers[i];

  (void)fds;
  (void)n_fds;

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " handle_peer_read start " YELLOW "slot=%d" RESET " " YELLOW "fd=%d" RESET "\n", i, c->fd);
#endif

  for (;;) {
    ssize_t n = recv(c->fd, tmp, sizeof(tmp), 0);

    if (n > 0) {
#ifdef DEBUG
      VLOG(GREEN "[tracker]" RESET " recv " YELLOW "fd=%d" RESET " " YELLOW "bytes=%zd" RESET "\n", c->fd, n);
#endif

      if (c->in_len + (size_t)n > sizeof(c->inbuf)) {
        VLOG(RED "[tracker]" RESET " message too long: closing connection " YELLOW "fd=%d" RESET " " YELLOW "buffer_size=%zu" RESET " " YELLOW "received=%zd" RESET "\n", c->fd, c->in_len, n);
        peer_mark_close(c);
        return -1;
      }

      memcpy(c->inbuf + c->in_len, tmp, (size_t)n);
      c->in_len += (size_t)n;

#ifdef DEBUG
      VLOG(GREEN "[tracker]" RESET " buffer append " YELLOW "fd=%d" RESET " " YELLOW "new_in_len=%zu" RESET "\n", c->fd, c->in_len);
#endif

      while (1) {
        char *nl = memchr(c->inbuf, '\n', c->in_len);
        size_t line_len;
        size_t payload_len;

        if (nl == NULL) {
#ifdef DEBUG
          VLOG(GREEN "[tracker]" RESET " no complete line yet " YELLOW "fd=%d" RESET " " YELLOW "buffered=%zu" RESET "\n", c->fd, c->in_len);
#endif
          break;
        }

        line_len = (size_t)(nl - c->inbuf) + 1;
        payload_len = line_len;

        if (payload_len > 0 && c->inbuf[payload_len - 1] == '\n') {
          payload_len--;
        }
        if (payload_len > 0 && c->inbuf[payload_len - 1] == '\r') {
          payload_len--;
        }

#ifdef DEBUG
        VLOG(GREEN "[tracker]" RESET " line delimiter found " YELLOW "fd=%d" RESET " " YELLOW "line_len=%zu" RESET " " YELLOW "payload_len=%zu" RESET "\n", c->fd, line_len, payload_len);
#endif

        if (payload_len == 0) {
          log_protocol_inbound(&c->addr, "");
          VLOG(RED "[tracker]" RESET " empty message received " YELLOW "fd=%d" RESET "\n", c->fd);
          peer_on_malformed_message(c);
        } else {
          char *line = malloc(payload_len + 1);
          if (line == NULL) {
            VLOG(RED "[tracker]" RESET " cannot read request: memory unavailable " YELLOW "fd=%d" RESET " " YELLOW "size=%zu" RESET "\n", c->fd, payload_len);
            peer_mark_close(c);
            return -1;
          }

          memcpy(line, c->inbuf, payload_len);
          line[payload_len] = '\0';

          log_protocol_inbound(&c->addr, line);

#ifdef DEBUG
          VLOG(GREEN "[tracker]" RESET " complete line extracted " YELLOW "fd=%d" RESET " " YELLOW "line='%s'" RESET "\n", c->fd, line);
#endif

          if (submit_owned_line_now(pool, c, line) < 0) {
            VLOG(RED "[tracker]" RESET " request abandoned: closing connection " YELLOW "fd=%d" RESET "\n", c->fd);
            peer_mark_close(c);
            return -1;
          }
        }

        // on copie de c->inbuf vers la fin
        memmove(c->inbuf, c->inbuf + line_len, c->in_len - line_len);
        c->in_len -= line_len;

#ifdef DEBUG
        VLOG(GREEN "[tracker]" RESET " buffer compacted " YELLOW "fd=%d" RESET " " YELLOW "remaining=%zu" RESET "\n", c->fd, c->in_len);
#endif

        if (peer_should_close(c)) {
#ifdef DEBUG
          VLOG(GREEN "[tracker]" RESET " handle_peer_read stop because peer marked closing " YELLOW "fd=%d" RESET "\n", c->fd);
#endif
          return -1;
        }
      }

      continue;
    }

    if (n == 0) {
#ifdef DEBUG
      VLOG(RED "[tracker]" RESET " recv EOF peer disconnected " YELLOW "fd=%d" RESET "\n", c->fd);
#endif
      peer_mark_close(c);
      return -1;
    }

    if (errno == EINTR) {
#ifdef DEBUG
      VLOG(GREEN "[tracker]" RESET " recv interrupted " YELLOW "fd=%d" RESET " action=retry\n", c->fd);
#endif
      continue;
    }

    if (errno == EAGAIN || errno == EWOULDBLOCK) {
#ifdef DEBUG
      VLOG(GREEN "[tracker]" RESET " recv would block " YELLOW "fd=%d" RESET " action=end_read_cycle\n", c->fd);
#endif
      return 0;
    }

    perror("recv");
#ifdef DEBUG
    VLOG(RED "[tracker]" RESET " recv fatal error " YELLOW "fd=%d" RESET " " YELLOW "errno=%d" RESET " action=close\n", c->fd, errno);
#endif
    peer_mark_close(c);
    return -1;
  }
}

/* ===========================================================================
 * accept_new_peers : drain toutes les connexions en attente
 * ===========================================================================
 * Appelée quand POLLIN se déclenche sur le listen_fd. Comme le listen_fd
 * est non-bloquant, on accepte en boucle jusqu'à EAGAIN.
 *
 * Pour chaque nouvelle connexion :
 *   - vérifie qu'on n'a pas atteint MAX_PEERS (sinon close direct)
 *   - met le fd en non-bloquant
 *   - crée le peer_state_t correspondant
 *   - l'ajoute aux structures fds[] et peers[] de la boucle poll
 *
 * Retourne 0 si OK (drain complet), -1 si erreur fatale.
 * ========================================================================== */
static int accept_new_peers(struct pollfd *fds, peer_state_t **peers, int *n_fds) {
  for (;;) {
    struct sockaddr_in addr;
    socklen_t len = sizeof(addr);
    int fd;
    peer_state_t *c;

#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " accept loop waiting on " YELLOW "listen_fd=%d" RESET " " YELLOW "current_n_fds=%d" RESET "\n", g_listen_fd, *n_fds);
#endif

    fd = accept(g_listen_fd, (struct sockaddr *)&addr, &len);
    if (fd < 0) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        /* Drain complet : plus rien en attente */
#ifdef DEBUG
        VLOG(GREEN "[tracker]" RESET " accept loop drained all pending connections\n");
#endif
        return 0;
      }
      if (errno == EINTR) {
#ifdef DEBUG
        VLOG(GREEN "[tracker]" RESET " accept interrupted by signal, retry\n");
#endif
        continue;
      }

      perror("accept");
      VLOG(RED "[tracker]" RESET " accept failed " YELLOW "errno=%d" RESET "\n", errno);
      return -1;
    }

    /* Limite de sécurité : MAX_PEERS connexions simultanées maximum.
     * Au-delà, on refuse la connexion proprement. */
    if (*n_fds >= MAX_PEERS + 1) {
      VLOG(YELLOW "[tracker]" RESET " connection refused: peer limit reached " YELLOW "fd=%d" RESET "\n", fd);
      close(fd);
      continue;
    }

    if (set_nonblocking(fd) < 0) {
      perror("fcntl(peer_fd)");
      VLOG(RED "[tracker]" RESET " connection refused: socket configuration failed " YELLOW "fd=%d" RESET "\n", fd);
      close(fd);
      continue;
    }

    c = peer_create(fd, addr);
    if (c == NULL) {
      perror("peer_create");
      VLOG(RED "[tracker]" RESET " connection refused: cannot allocate peer state " YELLOW "fd=%d" RESET "\n", fd);
      close(fd);
      continue;
    }

    /* Enregistre dans les tableaux parallèles fds[] et peers[]
     * (slot identique dans les deux). */
    fds[*n_fds].fd = fd;
    fds[*n_fds].events = POLLIN;
    fds[*n_fds].revents = 0;
    peers[*n_fds] = c;

#ifdef DEBUG
    {
      char ip[INET_ADDRSTRLEN];
      addr_to_str(&addr, ip, sizeof(ip));
      VLOG(GREEN "[tracker]" RESET " accept registered " YELLOW "peer=%s:%d" RESET " " YELLOW "slot=%d" RESET " " YELLOW "fd=%d" RESET "\n", ip, ntohs(addr.sin_port), *n_fds, fd);
    }
#endif

    (*n_fds)++;
    log_peer_event("peer connected", &addr, fd, *n_fds - 1);

#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " accept complete " YELLOW "new_n_fds=%d" RESET "\n", *n_fds);
#endif
  }
}

static void usage(const char *prog) {
  fprintf(stderr,
          "Usage: %s [-v] [-a ip] [-p port]\n"
          "  -v       verbose\n"
          "  -a ip    bind address (default: %s)\n"
          "  -p port  listen port   (default: %d)\n",
          prog, DEFAULT_IP, DEFAULT_PORT);
}

int main(int argc, char **argv) {
  struct config cfg;
  struct pollfd fds[MAX_PEERS + 1];
  peer_state_t *peers[MAX_PEERS + 1];
  struct sockaddr_in addr;
  thpool_t *pool;
  int port;
  const char *ip;
  int n_fds = 1;

  loadConfig(DEFAULT_CONFIG, &cfg);

  port = cfg.port;
  ip = cfg.address;

  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "-v") == 0) {
      verbose = 1;
    } else if (strcmp(argv[i], "-a") == 0 && i + 1 < argc) {
      ip = argv[++i];
    } else if (strcmp(argv[i], "-p") == 0 && i + 1 < argc) {
      port = atoi(argv[++i]);
    } else {
      usage(argv[0]);
      return 1;
    }
  }

  logInit("tracker.log");
  logSetVerbose(verbose);

  LOG(GREEN "[tracker]" RESET " tracker startup "
      YELLOW "ip=%s" RESET " "
      YELLOW "port=%d" RESET " "
      YELLOW "verbose=%s" RESET "\n",
      ip, port, verbose ? "yes" : "no");

  signal(SIGINT, on_signal);
  signal(SIGTERM, on_signal);
#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " signals installed " YELLOW "SIGINT/SIGTERM" RESET "\n");
#endif

  g_listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (g_listen_fd < 0) {
    perror("socket");
    LOG(RED "[tracker]" RESET " startup failed: socket creation failed " YELLOW "errno=%d" RESET "\n", errno);
    logClose();
    return 1;
  }

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " socket created " YELLOW "listen_fd=%d" RESET "\n", g_listen_fd);
#endif

  int opt = 1;
  // autorise reutilisation rapide de ip+port avec SO_REUSEADDR
  if (setsockopt(g_listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
    perror("setsockopt");
    LOG(RED "[tracker]" RESET " startup failed: socket option failed " YELLOW "errno=%d" RESET "\n", errno);
    close(g_listen_fd);
    logClose();
    return 1;
  }


#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " setsockopt " YELLOW "SO_REUSEADDR" RESET " ok " YELLOW "listen_fd=%d" RESET "\n", g_listen_fd);
#endif

  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons((uint16_t)port);

  if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
    fprintf(stderr, "inet_pton failed for address '%s'\n", ip);
    LOG(RED "[tracker]" RESET " startup failed: invalid IP address " YELLOW "ip=%s" RESET "\n", ip);
    close(g_listen_fd);
    logClose();
    return 1;
  }

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " inet_pton ok " YELLOW "ip=%s" RESET "\n", ip);
#endif

  if (bind(g_listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    perror("bind");
    LOG(RED "[tracker]" RESET " startup failed: address already in use or unavailable " YELLOW "address=%s:%d" RESET " " YELLOW "errno=%d" RESET "\n", ip, port, errno);
    close(g_listen_fd);
    logClose();
    return 1;
  }

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET
       " bind ok "
       YELLOW "ip=%s" RESET
       " " YELLOW "port=%d" RESET "\n", ip, port);
#endif

  if (listen(g_listen_fd, 32) < 0) {
    perror("listen");
    LOG(RED "[tracker]" RESET " startup failed: TCP listen failed " YELLOW "errno=%d" RESET "\n", errno);
    close(g_listen_fd);
    logClose();
    return 1;
  }

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " listen ok " YELLOW "fd=%d" RESET " backlog=32\n", g_listen_fd);
#endif

  if (set_nonblocking(g_listen_fd) < 0) {
    perror("fcntl(listen_fd)");
    LOG(RED "[tracker]" RESET " startup failed: listen socket cannot be configured " YELLOW "errno=%d" RESET "\n", errno);
    close(g_listen_fd);
    logClose();
    return 1;
  }

  /* Ignore SIGPIPE : on gère les écritures sur socket fermée via send()+
   * MSG_NOSIGNAL dans protocole.c. Sans ça, un peer qui ferme brutalement
   * pendant qu'on écrit la réponse tuerait tout le tracker. */
  signal(SIGPIPE, SIG_IGN);

  memset(&g_tracker, 0, sizeof(g_tracker));
  g_tracker.sockfd = g_listen_fd;
  g_tracker.addr = addr;

  /* Initialisation des deux index. */
  g_tracker.peers = pt_create(PEER_TABLE_BUCKETS);
  g_tracker.files = ft_create(FILE_TABLE_BUCKETS);
  if (g_tracker.peers == NULL || g_tracker.files == NULL) {
    LOG(RED "[tracker]" RESET " startup failed: memory indexes unavailable\n");
    if (g_tracker.peers) pt_destroy(g_tracker.peers);
    if (g_tracker.files) ft_destroy(g_tracker.files);
    close(g_listen_fd);
    logClose();
    return 1;
  }

  LOG(GREEN "[tracker]" RESET " network ready "
      YELLOW "address=%s:%d" RESET " "
      YELLOW "protocol=tcp" RESET " "
      YELLOW "max_peers=%d" RESET " "
      YELLOW "worker_threads=%d" RESET " "
      YELLOW "poll_timeout_ms=%d" RESET "\n",
      ip, port, MAX_PEERS, N_THREADS, POLL_TIMEOUT_MS);

  pool = thpool_create(N_THREADS);
  if (pool == NULL) {
    fprintf(stderr, "thpool_create failed\n");
    LOG(RED "[tracker]" RESET " startup failed: worker creation failed " YELLOW "threads=%d" RESET "\n", N_THREADS);
    close(g_listen_fd);
    logClose();
    return 1;
  }

  g_pool = pool;
#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " pool registered " YELLOW "threads=%d" RESET "\n", N_THREADS);
#endif

  memset(fds, 0, sizeof(fds));
  memset(peers, 0, sizeof(peers));
  fds[0].fd = g_listen_fd;
  fds[0].events = POLLIN;

  while (!g_stop) {
    int ready = poll(fds, n_fds, POLL_TIMEOUT_MS);

    if (ready < 0) {
      if (errno == EINTR) {
        continue;
      }
      perror("poll");
      LOG(RED "[tracker]" RESET " fatal network error in poll " YELLOW "errno=%d" RESET "\n", errno);
      break;
    }

    if (ready == 0) {
      for (int i = 1; i < n_fds; i++) {
        if (peer_should_close(peers[i])) {
          close_slot(fds, peers, &n_fds, i);
          i--;
        }
      }
      continue;
    }

    if (fds[0].revents & POLLIN) {
      if (accept_new_peers(fds, peers, &n_fds) < 0) {
        LOG(RED "[tracker]" RESET " stop: cannot accept new connections\n");
        break;
      }
    }

    for (int i = 1; i < n_fds; i++) {
      short rev = fds[i].revents;

            
      if (rev & (POLLERR | POLLHUP | POLLNVAL)) {
        peer_mark_close(peers[i]);
      } else if (rev & POLLIN) {
        (void)handle_peer_read(pool, fds, peers, &n_fds, i);
      }

      if (peer_should_close(peers[i])) {
        close_slot(fds, peers, &n_fds, i);
        i--;
      }
    }
  }

  LOG(YELLOW "[tracker]" RESET " network loop stopped " YELLOW "remaining_peers=%d" RESET "\n", n_fds - 1);

  while (n_fds > 1) {
    close_slot(fds, peers, &n_fds, 1);
  }

  if (pool != NULL) {
    VLOG(YELLOW "[tracker]" RESET " stopping worker pool\n");
    thpool_destroy(pool);
    g_pool = NULL;
  }

  if (g_listen_fd >= 0) {
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " closing listen socket " YELLOW "fd=%d" RESET "\n", g_listen_fd);
#endif
    close(g_listen_fd);
    g_listen_fd = -1;
  }

  /* Détruit les deux tables. peer_table libère les peer_entry restantes
   * et leurs peer_file_ref. file_table libère les file_entry et holders.
   * Note : on détruit après thpool_destroy pour qu'aucun worker ne touche
   * encore aux tables. */
  if (g_tracker.peers != NULL) {
#ifdef DEBUG
      VLOG(GREEN "[tracker]" RESET " destroying peer index\n");
#endif
      pt_destroy(g_tracker.peers);
      g_tracker.peers = NULL;
  }
  if (g_tracker.files != NULL) {
#ifdef DEBUG
      VLOG(GREEN "[tracker]" RESET " destroying file index\n");
#endif
      ft_destroy(g_tracker.files);
      g_tracker.files = NULL;
  }
  
  LOG(GREEN "[tracker]" RESET " tracker stopped cleanly\n");
  logClose();
  return 0;
}
