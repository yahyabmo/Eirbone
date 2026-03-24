#include "thpool.h"
#include "tracker.h"
#include "protocole.h"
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

#define MAX_PEERS       90
#define N_THREADS         10
#define PEER_INBUF    8192
#define POLL_TIMEOUT_MS 1000
#define DEFAULT_PORT   12345
#define DEFAULT_IP     "127.0.0.1"

int verbose = 0;

/* tout passe par LOG() -> fichier + terminal si -v */
#define VLOG(...) LOG(__VA_ARGS__)

typedef struct pending_req {
  char *line;
  struct pending_req *next;
} pending_req_t;

typedef struct peer_state {
  int fd;
  struct sockaddr_in addr;

  char inbuf[PEER_INBUF];
  size_t in_len;

  int bad_streak;
  int closing;
  int refs;

  int busy;
  pending_req_t *q_head;
  pending_req_t *q_tail;

  pthread_mutex_t lock;
} peer_state_t;

typedef struct {
  peer_state_t *peer;
  int reply_fd;
  char *line;
} tracker_task_t;

static volatile sig_atomic_t g_stop = 0;
static int g_listen_fd = -1;
static thpool_t *g_pool = NULL;
static struct tracker g_tracker;
pthread_mutex_t g_peers_mutex = PTHREAD_MUTEX_INITIALIZER;

static void process_task(void *arg);

static void addr_to_str(const struct sockaddr_in *addr, char *buf, size_t bufsz) {
  if (!inet_ntop(AF_INET, &addr->sin_addr, buf, bufsz)) {
    snprintf(buf, bufsz, "?");
  }
}

static void log_addr_prefix(const char *tag, const struct sockaddr_in *addr, int fd) {
  char ip[INET_ADDRSTRLEN];
  addr_to_str(addr, ip, sizeof(ip));
  VLOG(GREEN "%s" RESET " " YELLOW "peer=%s:%d" RESET " " YELLOW "fd=%d" RESET "\n", tag, ip, ntohs(addr->sin_port), fd);
}

static void log_peer_snapshot(const char *tag, peer_state_t *c) {
#ifdef DEBUG
  char ip[INET_ADDRSTRLEN];
  int bad_streak, closing, refs, busy;
  size_t in_len;

  pthread_mutex_lock(&c->lock);
  bad_streak = c->bad_streak;
  closing = c->closing;
  refs = c->refs;
  busy = c->busy;
  in_len = c->in_len;
  pthread_mutex_unlock(&c->lock);

  addr_to_str(&c->addr, ip, sizeof(ip));
  VLOG(GREEN "%s" RESET " " YELLOW "peer=%s:%d" RESET " " YELLOW "fd=%d" RESET " " YELLOW "in_len=%zu" RESET " " YELLOW "bad_streak=%d" RESET " " YELLOW "closing=%d" RESET " " YELLOW "refs=%d" RESET " " YELLOW "busy=%d" RESET "\n",
       tag, ip, ntohs(c->addr.sin_port), c->fd, in_len, bad_streak, closing, refs, busy);
#else
  (void)tag;
  (void)c;
#endif
}

static int tracker_handle_request_line(int peer_fd,
                                       struct sockaddr_in peer_addr,
                                       char *line) {
  char *cmd = line;

  if (!cmd) {
    VLOG(RED "[tracker]" RESET " request handler received " YELLOW "NULL" RESET " line\n");
    return 1;
  }

  {
    char ip[INET_ADDRSTRLEN];
    addr_to_str(&peer_addr, ip, sizeof(ip));
    VLOG(GREEN "[tracker]" RESET " request begin " YELLOW "peer=%s:%d" RESET " " YELLOW "reply_fd=%d" RESET " " YELLOW "raw='%s'" RESET "\n",
         ip, ntohs(peer_addr.sin_port), peer_fd, line);
  }

  while (*cmd && isspace((unsigned char)*cmd)) cmd++;

  if (*cmd == '\0') {
    VLOG(RED "[tracker]" RESET " request rejected: empty command after trim\n");
    return 1;
  }

  if (strncmp(cmd, "id=\"", 4) == 0) {
    char *endq = strchr(cmd + 4, '"');
    if (!endq) {
      VLOG(RED "[tracker]" RESET " request rejected: malformed id prefix in " YELLOW "'%s'" RESET "\n", cmd);
      return 1;
    }

#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " request has id prefix: " YELLOW "'%.*s'" RESET "\n", (int)(endq - cmd + 1), cmd);
#endif
    cmd = endq + 1;

    while (*cmd && isspace((unsigned char)*cmd)) cmd++;

    if (*cmd == '\0') {
      VLOG(RED "[tracker]" RESET " request rejected: empty command after id prefix\n");
      return 1;
    }
  }

  VLOG(GREEN "[tracker]" RESET " dispatch " YELLOW "command='%s'" RESET "\n", cmd);

  if (strncmp(cmd, "announce", 8) == 0 &&
      (cmd[8] == '\0' || isspace((unsigned char)cmd[8]))) {
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " dispatch -> " YELLOW "handleAnnounce" RESET "\n");
#endif
    return handleAnnounce(&g_tracker, peer_fd, peer_addr, cmd);
  }

  VLOG(GREEN "[tracker]" RESET " command ignored silently: " YELLOW "'%s'" RESET "\n", cmd);
  return 2;
}

static void on_signal(int sig) {
  VLOG(GREEN "[tracker]" RESET " signal received " YELLOW "sig=%d" RESET " -> stopping main loop\n", sig);
  g_stop = 1;
}

static int set_nonblocking(int fd) {
  int flags;

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " set_nonblocking start " YELLOW "fd=%d" RESET "\n", fd);
#endif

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
  VLOG(GREEN "[tracker]" RESET " set_nonblocking success " YELLOW "fd=%d" RESET " " YELLOW "old_flags=%d" RESET " " YELLOW "new_flags=%d" RESET "\n",
       fd, flags, flags | O_NONBLOCK);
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

static void free_pending_queue_locked(peer_state_t *c) {
  pending_req_t *p = c->q_head;
  int dropped = 0;

  while (p) {
    pending_req_t *next = p->next;
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " drop pending request " YELLOW "fd=%d" RESET " " YELLOW "line='%s'" RESET "\n", c->fd, p->line ? p->line : "(null)");
#endif
    free(p->line);
    free(p);
    p = next;
    dropped++;
  }

  c->q_head = NULL;
  c->q_tail = NULL;

  VLOG(GREEN "[tracker]" RESET " free_pending_queue_locked " YELLOW "fd=%d" RESET " " YELLOW "dropped=%d" RESET "\n", c->fd, dropped);
}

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

  VLOG(GREEN "[tracker]" RESET " peer_unref " YELLOW "fd=%d" RESET " " YELLOW "refs=%d" RESET " " YELLOW "do_free=%d" RESET "\n", c->fd, refs_after, do_free);

  if (do_free) {
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " peer_unref destroy peer " YELLOW "fd=%d" RESET "\n", c->fd);
#endif
    pthread_mutex_destroy(&c->lock);
    free(c);
  }
}

static peer_state_t *peer_create(int fd, struct sockaddr_in addr) {
  peer_state_t *c = calloc(1, sizeof(*c));
  if (!c) {
    VLOG(RED "[tracker]" RESET " peer_create calloc failed " YELLOW "fd=%d" RESET "\n", fd);
    return NULL;
  }

  c->fd = fd;
  c->addr = addr;
  c->in_len = 0;
  c->bad_streak = 0;
  c->closing = 0;
  c->refs = 1;
  c->busy = 0;
  c->q_head = NULL;
  c->q_tail = NULL;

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
  VLOG(GREEN "[tracker]" RESET " peer_should_close " YELLOW "fd=%d" RESET " " YELLOW "-> %d" RESET "\n", c->fd, r);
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

  VLOG(RED "[tracker]" RESET " malformed_message " YELLOW "fd=%d" RESET " " YELLOW "streak=%d" RESET " " YELLOW "closing=%d" RESET "\n",
       c->fd, streak, closing);
}

static void close_slot(struct pollfd *fds,
                       peer_state_t **peers,
                       int *n_fds,
                       int i) {
  char ip[INET_ADDRSTRLEN];
  int port = ntohs(peers[i]->addr.sin_port);
  int closing_fd = fds[i].fd;

  addr_to_str(&peers[i]->addr, ip, sizeof(ip));
  VLOG(GREEN "[tracker]" RESET " close_slot begin " YELLOW "slot=%d" RESET " " YELLOW "peer=%s:%d" RESET " " YELLOW "fd=%d" RESET " " YELLOW "n_fds=%d" RESET "\n",
       i, ip, port, closing_fd, *n_fds);

  pthread_mutex_lock(&peers[i]->lock);
  free_pending_queue_locked(peers[i]);
  pthread_mutex_unlock(&peers[i]->lock);

  close(fds[i].fd);
  VLOG(GREEN "[tracker]" RESET " close_slot closed " YELLOW "fd=%d" RESET "\n", closing_fd);

  peer_unref(peers[i]);

  if (i != *n_fds - 1) {
    VLOG(GREEN "[tracker]" RESET " close_slot move last " YELLOW "slot=%d" RESET " into " YELLOW "slot=%d" RESET "\n", *n_fds - 1, i);
    fds[i] = fds[*n_fds - 1];
    peers[i] = peers[*n_fds - 1];
  }

  (*n_fds)--;
  VLOG(GREEN "[tracker]" RESET " close_slot end " YELLOW "new_n_fds=%d" RESET "\n", *n_fds);
}

static int submit_owned_line_now(thpool_t *pool,
                                 peer_state_t *peer,
                                 char *owned_line) {
  tracker_task_t *t = calloc(1, sizeof(*t));
  if (!t) {
    VLOG(RED "[tracker]" RESET " submit_owned_line_now calloc failed\n");
    free(owned_line);
    return -1;
  }

  t->reply_fd = dup(peer->fd);
  if (t->reply_fd < 0) {
    VLOG(RED "[tracker]" RESET " submit_owned_line_now dup failed " YELLOW "fd=%d" RESET " " YELLOW "errno=%d" RESET "\n",
         peer->fd, errno);
    free(owned_line);
    free(t);
    return -1;
  }

  t->line = owned_line;
  t->peer = peer;

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " submit_owned_line_now prepare task " YELLOW "peer_fd=%d" RESET " " YELLOW "reply_fd=%d" RESET " " YELLOW "line='%s'" RESET "\n",
       peer->fd, t->reply_fd, t->line);
#endif

  peer_ref(peer);

  if (thpool_submit(pool, process_task, t) < 0) {
    VLOG(RED "[tracker]" RESET " submit_owned_line_now thpool_submit failed " YELLOW "peer_fd=%d" RESET "\n", peer->fd);
    close(t->reply_fd);
    free(t->line);
    peer_unref(peer);
    free(t);
    return -1;
  }

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " submit_owned_line_now submitted " YELLOW "peer_fd=%d" RESET " " YELLOW "reply_fd=%d" RESET "\n",
       peer->fd, t->reply_fd);
#endif
  return 0;
}

static int enqueue_or_dispatch_line(thpool_t *pool,
                                    peer_state_t *peer,
                                    char *owned_line) {
  int must_dispatch = 0;

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " enqueue_or_dispatch_line begin " YELLOW "fd=%d" RESET " " YELLOW "line='%s'" RESET "\n", peer->fd, owned_line);
#endif

  pthread_mutex_lock(&peer->lock);

  if (peer->closing) {
    pthread_mutex_unlock(&peer->lock);
    VLOG(RED "[tracker]" RESET " enqueue_or_dispatch_line reject because closing " YELLOW "fd=%d" RESET "\n", peer->fd);
    free(owned_line);
    return -1;
  }

  if (!peer->busy && peer->q_head == NULL) {
    peer->busy = 1;
    must_dispatch = 1;
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " enqueue_or_dispatch_line immediate dispatch " YELLOW "fd=%d" RESET "\n", peer->fd);
#endif
  } else {
    pending_req_t *node = malloc(sizeof(*node));
    if (!node) {
      pthread_mutex_unlock(&peer->lock);
      VLOG(RED "[tracker]" RESET " enqueue_or_dispatch_line queue alloc failed " YELLOW "fd=%d" RESET "\n", peer->fd);
      free(owned_line);
      return -1;
    }

    node->line = owned_line;
    node->next = NULL;

    if (peer->q_tail) {
      peer->q_tail->next = node;
    } else {
      peer->q_head = node;
    }
    peer->q_tail = node;

#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " enqueue_or_dispatch_line queued " YELLOW "fd=%d" RESET " " YELLOW "line='%s'" RESET "\n", peer->fd, owned_line);
#endif
  }

  pthread_mutex_unlock(&peer->lock);

  if (must_dispatch) {
    if (submit_owned_line_now(pool, peer, owned_line) < 0) {
      pthread_mutex_lock(&peer->lock);
      peer->busy = 0;
      peer->closing = 1;
      pthread_mutex_unlock(&peer->lock);

      VLOG(RED "[tracker]" RESET " enqueue_or_dispatch_line dispatch failed " YELLOW "fd=%d" RESET " -> closing\n", peer->fd);
      return -1;
    }
  }

  return 0;
}

static void dispatch_next_or_release(peer_state_t *peer) {
  char *next_line = NULL;

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " dispatch_next_or_release begin " YELLOW "fd=%d" RESET "\n", peer->fd);
#endif

  pthread_mutex_lock(&peer->lock);

  if (peer->closing) {
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " dispatch_next_or_release peer closing " YELLOW "fd=%d" RESET " -> purge queue\n", peer->fd);
#endif
    free_pending_queue_locked(peer);
    peer->busy = 0;
    pthread_mutex_unlock(&peer->lock);
    return;
  }

  if (peer->q_head) {
    pending_req_t *node = peer->q_head;
    peer->q_head = node->next;
    if (!peer->q_head) {
      peer->q_tail = NULL;
    }
    next_line = node->line;
    free(node);
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " dispatch_next_or_release popped next line " YELLOW "fd=%d" RESET " " YELLOW "line='%s'" RESET "\n",
         peer->fd, next_line);
#endif
  } else {
    peer->busy = 0;
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " dispatch_next_or_release no queued request " YELLOW "fd=%d" RESET " -> busy=0\n", peer->fd);
#endif
  }

  pthread_mutex_unlock(&peer->lock);

  if (next_line) {
    if (submit_owned_line_now(g_pool, peer, next_line) < 0) {
      VLOG(RED "[tracker]" RESET " dispatch_next_or_release submit failed " YELLOW "fd=%d" RESET "\n", peer->fd);
      peer_mark_close(peer);

      pthread_mutex_lock(&peer->lock);
      free_pending_queue_locked(peer);
      peer->busy = 0;
      pthread_mutex_unlock(&peer->lock);
    }
  }
}

static void process_task(void *arg) {
  tracker_task_t *t = (tracker_task_t *)arg;
  int rc;

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " worker start " YELLOW "peer_fd=%d" RESET " " YELLOW "reply_fd=%d" RESET " " YELLOW "line='%s'" RESET "\n",
       t->peer->fd, t->reply_fd, t->line);
#endif

  rc = tracker_handle_request_line(t->reply_fd, t->peer->addr, t->line);

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " worker end " YELLOW "peer_fd=%d" RESET " " YELLOW "reply_fd=%d" RESET " " YELLOW "rc=%d" RESET " " YELLOW "line='%s'" RESET "\n",
       t->peer->fd, t->reply_fd, rc, t->line);
#endif

  if (rc == 0) {
    peer_on_valid_message(t->peer);
  } else if (rc == 1) {
    peer_on_malformed_message(t->peer);
  } else {
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " worker info ignored command " YELLOW "peer_fd=%d" RESET "\n", t->peer->fd);
#endif
  }

  close(t->reply_fd);
#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " worker closed " YELLOW "reply_fd=%d" RESET "\n", t->reply_fd);
#endif

  free(t->line);
#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " worker freed line buffer\n");
#endif

  dispatch_next_or_release(t->peer);

  peer_unref(t->peer);
  free(t);

#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " worker task fully released\n");
#endif
}

static int accept_new_peers(struct pollfd *fds,
                            peer_state_t **peers,
                            int *n_fds) {
  for (;;) {
    struct sockaddr_in addr;
    socklen_t len = sizeof(addr);

#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " accept loop waiting on " YELLOW "listen_fd=%d" RESET " " YELLOW "current_n_fds=%d" RESET "\n", g_listen_fd, *n_fds);
#endif

    int fd = accept(g_listen_fd, (struct sockaddr *)&addr, &len);
    if (fd < 0) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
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
      VLOG(RED "[tracker]" RESET " accept fatal error " YELLOW "errno=%d" RESET "\n", errno);
      return -1;
    }

    log_addr_prefix("[tracker] accept success", &addr, fd);

    if (*n_fds >= MAX_PEERS + 1) {
      VLOG(RED "[tracker]" RESET " max peers reached -> rejecting " YELLOW "fd=%d" RESET "\n", fd);
      close(fd);
      continue;
    }

    if (set_nonblocking(fd) < 0) {
      perror("fcntl(peer_fd)");
      VLOG(RED "[tracker]" RESET " set_nonblocking failed for accepted " YELLOW "fd=%d" RESET "\n", fd);
      close(fd);
      continue;
    }

    peer_state_t *c = peer_create(fd, addr);
    if (!c) {
      perror("peer_create");
      VLOG(RED "[tracker]" RESET " peer_create failed for " YELLOW "fd=%d" RESET "\n", fd);
      close(fd);
      continue;
    }

    fds[*n_fds].fd = fd;
    fds[*n_fds].events = POLLIN;
    fds[*n_fds].revents = 0;
    peers[*n_fds] = c;

#ifdef DEBUG
    {
      char ip[INET_ADDRSTRLEN];
      addr_to_str(&addr, ip, sizeof(ip));
      VLOG(GREEN "[tracker]" RESET " accept registered " YELLOW "peer=%s:%d" RESET " -> " YELLOW "slot=%d" RESET " " YELLOW "fd=%d" RESET "\n",
           ip, ntohs(addr.sin_port), *n_fds, fd);
    }
#endif

    (*n_fds)++;
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " accept complete " YELLOW "new_n_fds=%d" RESET "\n", *n_fds);
#endif
  }
}

static int handle_peer_read(thpool_t *pool,
                            struct pollfd *fds,
                            peer_state_t **peers,
                            int *n_fds,
                            int i) {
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
        VLOG(RED "[tracker]" RESET " input overflow " YELLOW "fd=%d" RESET " " YELLOW "in_len=%zu" RESET " " YELLOW "add=%zd" RESET " " YELLOW "cap=%zu" RESET "\n",
             c->fd, c->in_len, n, sizeof(c->inbuf));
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
        if (!nl) {
#ifdef DEBUG
          VLOG(GREEN "[tracker]" RESET " no complete line yet " YELLOW "fd=%d" RESET " " YELLOW "buffered=%zu" RESET "\n", c->fd, c->in_len);
#endif
          break;
        }

        size_t line_len = (size_t)(nl - c->inbuf) + 1;
        size_t payload_len = line_len;

        if (payload_len > 0 && c->inbuf[payload_len - 1] == '\n') payload_len--;
        if (payload_len > 0 && c->inbuf[payload_len - 1] == '\r') payload_len--;

#ifdef DEBUG
        VLOG(GREEN "[tracker]" RESET " line delimiter found " YELLOW "fd=%d" RESET " " YELLOW "line_len=%zu" RESET " " YELLOW "payload_len=%zu" RESET "\n",
             c->fd, line_len, payload_len);
#endif

        if (payload_len == 0) {
          VLOG(RED "[tracker]" RESET " empty line received " YELLOW "fd=%d" RESET " -> malformed\n", c->fd);
          peer_on_malformed_message(c);
        } else {
          char *line = malloc(payload_len + 1);
          if (!line) {
            VLOG(RED "[tracker]" RESET " malloc line failed " YELLOW "fd=%d" RESET " " YELLOW "payload_len=%zu" RESET "\n", c->fd, payload_len);
            peer_mark_close(c);
            return -1;
          }

          memcpy(line, c->inbuf, payload_len);
          line[payload_len] = '\0';

#ifdef DEBUG
          VLOG(GREEN "[tracker]" RESET " complete line extracted " YELLOW "fd=%d" RESET " " YELLOW "line='%s'" RESET "\n", c->fd, line);
#endif

          if (enqueue_or_dispatch_line(pool, c, line) < 0) {
            VLOG(RED "[tracker]" RESET " enqueue_or_dispatch_line failed " YELLOW "fd=%d" RESET " -> close peer\n", c->fd);
            peer_mark_close(c);
            return -1;
          }
        }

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
      VLOG(GREEN "[tracker]" RESET " recv interrupted " YELLOW "fd=%d" RESET " -> retry\n", c->fd);
#endif
      continue;
    }

    if (errno == EAGAIN || errno == EWOULDBLOCK) {
#ifdef DEBUG
      VLOG(GREEN "[tracker]" RESET " recv would block " YELLOW "fd=%d" RESET " -> end read cycle\n", c->fd);
#endif
      return 0;
    }

    perror("recv");
#ifdef DEBUG
    VLOG(RED "[tracker]" RESET " recv fatal error " YELLOW "fd=%d" RESET " " YELLOW "errno=%d" RESET " -> close\n", c->fd, errno);
#endif
    peer_mark_close(c);
    return -1;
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
  loadConfig(DEFAULT_CONFIG, &cfg);

  int port = cfg.port;
  const char *ip = cfg.address;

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

  LOG(GREEN"[tracker]"RESET" ===== startup begin =====\n");
  LOG(GREEN"[tracker]"RESET" argv parsed verbose="YELLOW"%d"RESET" ip="YELLOW"%s"RESET" port="YELLOW"%d"RESET" threads="YELLOW"%d"RESET"\n",
      verbose, ip, port, N_THREADS);

  signal(SIGINT, on_signal);
  signal(SIGTERM, on_signal);
  VLOG(GREEN "[tracker]" RESET " signals installed " YELLOW "SIGINT/SIGTERM" RESET "\n");

  g_listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (g_listen_fd < 0) {
    perror("socket");
    LOG("[tracker] socket creation failed errno=%d\n", errno);
    logClose();
    return 1;
  }
  VLOG(GREEN "[tracker]" RESET " socket created " YELLOW "listen_fd=%d" RESET "\n", g_listen_fd);

  int opt = 1;
  // setsocketopt To reuse immediatly bind without waiting after closing socket server
  if (setsockopt(g_listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
    perror("setsockopt");
    LOG("[tracker] setsockopt SO_REUSEADDR failed fd=%d errno=%d\n", g_listen_fd, errno);
    close(g_listen_fd);
    logClose();
    return 1;
  }
  VLOG(GREEN "[tracker]" RESET " setsockopt " YELLOW "SO_REUSEADDR" RESET " ok " YELLOW "listen_fd=%d" RESET "\n", g_listen_fd);

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons((uint16_t)port);

  if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
    fprintf(stderr, "inet_pton failed for address '%s'\n", ip);
    LOG("[tracker] inet_pton failed ip=%s\n", ip);
    close(g_listen_fd);
    logClose();
    return 1;
  }
  VLOG(GREEN "[tracker]" RESET " inet_pton ok " YELLOW "ip=%s" RESET "\n", ip);

  if (bind(g_listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    perror("bind");
    LOG("[tracker] bind failed ip=%s port=%d errno=%d\n", ip, port, errno);
    close(g_listen_fd);
    logClose();
    return 1;
  }
  VLOG(GREEN "[tracker]" RESET " bind ok " YELLOW "ip=%s" RESET " " YELLOW "port=%d" RESET "\n", ip, port);

  if (listen(g_listen_fd, 32) < 0) {
    perror("listen");
    LOG("[tracker] listen failed fd=%d errno=%d\n", g_listen_fd, errno);
    close(g_listen_fd);
    logClose();
    return 1;
  }
  VLOG(GREEN "[tracker]" RESET " listen ok " YELLOW "fd=%d" RESET " backlog=32\n", g_listen_fd);

  if (set_nonblocking(g_listen_fd) < 0) {
    perror("fcntl(listen_fd)");
    LOG("[tracker] failed to set listen fd nonblocking fd=%d errno=%d\n", g_listen_fd, errno);
    close(g_listen_fd);
    logClose();
    return 1;
  }

  memset(&g_tracker, 0, sizeof(g_tracker));
  g_tracker.sockfd = g_listen_fd;
  g_tracker.addr = addr;
  g_tracker.peers = NULL;

  LOG(GREEN"[tracker]"RESET" listening on"YELLOW"%s:%d"RESET" with "YELLOW"%d"RESET" threads\n", ip, port, N_THREADS);
#ifdef DEBUG
  VLOG(GREEN "[tracker]" RESET " tracker state initialized " YELLOW "sockfd=%d" RESET " " YELLOW "peers=%p" RESET "\n",
       g_tracker.sockfd, (void *)g_tracker.peers);
#endif

  thpool_t *pool = thpool_create(N_THREADS);
  if (!pool) {
    fprintf(stderr, "thpool_create failed\n");
    LOG("[tracker] thpool_create failed threads=%d\n", N_THREADS);
    close(g_listen_fd);
    logClose();
    return 1;
  }

  g_pool = pool;
  VLOG(GREEN "[tracker]" RESET " thread pool created " YELLOW "pool=%p" RESET " " YELLOW "thread=%d" RESET "\n", (void *)pool, N_THREADS);

  struct pollfd fds[MAX_PEERS + 1];
  peer_state_t *peers[MAX_PEERS + 1];
  memset(fds, 0, sizeof(fds));
  memset(peers, 0, sizeof(peers));

  int n_fds = 1;
  fds[0].fd = g_listen_fd;
  fds[0].events = POLLIN;

#ifdef DEBUG
  printf("[tracker] poll table initialized n_fds=%d listen_slot=0 listen_fd=%d\n", n_fds, g_listen_fd);
#endif
  while (!g_stop) {
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " poll waiting " YELLOW "n_fds=%d" RESET " " YELLOW "timeout_ms=%d" RESET "\n", n_fds, POLL_TIMEOUT_MS);
#endif
    int ready = poll(fds, n_fds, POLL_TIMEOUT_MS);

    if (ready < 0) {
      if (errno == EINTR) {
#ifdef DEBUG
        VLOG(GREEN "[tracker]" RESET " poll interrupted by signal -> continue\n");
#endif
        continue;
      }
      perror("poll");
      LOG("[tracker] poll fatal error errno=%d\n", errno);
      break;
    }
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " poll returned " YELLOW "ready=%d" RESET "\n", ready);
#endif
    if (ready == 0) {
#ifdef DEBUG
      VLOG(GREEN "[tracker]" RESET " poll timeout -> maintenance sweep\n");
#endif
      for (int i = 1; i < n_fds; i++) {
#ifdef DEBUG
        VLOG(GREEN "[tracker]" RESET " maintenance check " YELLOW "slot=%d" RESET " " YELLOW "fd=%d" RESET "\n", i, peers[i]->fd);
#endif
        if (peer_should_close(peers[i])) {
#ifdef DEBUG
          VLOG(GREEN "[tracker]" RESET " maintenance closing " YELLOW "slot=%d" RESET " " YELLOW "fd=%d" RESET "\n", i, peers[i]->fd);
#endif
          close_slot(fds, peers, &n_fds, i);
          i--;
        }
      }
      continue;
    }

    if (fds[0].revents) {
#ifdef DEBUG
      VLOG(GREEN "[tracker]" RESET " listen socket " YELLOW "revents=0x%x" RESET "\n", fds[0].revents);
#endif
    }

    if (fds[0].revents & POLLIN) {
#ifdef DEBUG
      VLOG(GREEN "[tracker]" RESET " new incoming connection(s) detected\n");
#endif
      if (accept_new_peers(fds, peers, &n_fds) < 0) {
        LOG("[tracker] accept_new_peers returned error -> break main loop\n");
        break;
      }
    }

    for (int i = 1; i < n_fds; i++) {
      short rev = fds[i].revents;

      if (rev) {
#ifdef DEBUG
        VLOG(GREEN "[tracker]" RESET " peer " YELLOW "slot=%d" RESET " " YELLOW "fd=%d" RESET " " YELLOW "revents=0x%x" RESET "\n", i, fds[i].fd, rev);
#endif
      }

      if (rev & (POLLERR | POLLHUP | POLLNVAL)) {
#ifdef DEBUG
        VLOG(RED "[tracker]" RESET " peer " YELLOW "slot=%d" RESET " " YELLOW "fd=%d" RESET " poll error/hup/nval -> mark close\n", i, fds[i].fd);
#endif
        peer_mark_close(peers[i]);
      } else if (rev & POLLIN) {
#ifdef DEBUG
        VLOG(GREEN "[tracker]" RESET " peer " YELLOW "slot=%d" RESET " " YELLOW "fd=%d" RESET " readable\n", i, fds[i].fd);
#endif
        (void)handle_peer_read(pool, fds, peers, &n_fds, i);
      }

      if (peer_should_close(peers[i])) {
#ifdef DEBUG
        VLOG(GREEN "[tracker]" RESET " peer " YELLOW "slot=%d" RESET " " YELLOW "fd=%d" RESET " scheduled for close now\n", i, fds[i].fd);
#endif
        close_slot(fds, peers, &n_fds, i);
        i--;
      }
    }
  }

  LOG("[tracker] main loop stopped g_stop=%d n_fds=%d\n", (int)g_stop, n_fds);

  while (n_fds > 1) {
#ifdef DEBUG
    VLOG(GREEN "[tracker]" RESET " shutdown close remaining peer slot=1 " YELLOW "fd=%d" RESET "\n", fds[1].fd);
#endif
    close_slot(fds, peers, &n_fds, 1);
  }

  if (pool) {
    VLOG(GREEN "[tracker]" RESET " destroying thread pool " YELLOW "pool=%p" RESET "\n", (void *)pool);
    thpool_destroy(pool);
    g_pool = NULL;
  }

  if (g_listen_fd >= 0) {
    VLOG(GREEN "[tracker]" RESET " closing listen " YELLOW "fd=%d" RESET "\n", g_listen_fd);
    close(g_listen_fd);
    g_listen_fd = -1;
  }

  LOG("[tracker] ===== shutdown complete =====\n");
  logClose();
  return 0;
}
