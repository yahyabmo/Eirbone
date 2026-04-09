#include "protocole.h"
#include "peers.h"
#include "tracker.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>

#define REPLY_BUF_SIZE 65536
#define FIXED_PIECE_SIZE 1024

static int send_text(int fd, const char *msg) {
    size_t len = strlen(msg);
    while (len > 0) {
        ssize_t n = write(fd, msg, len);
        if (n <= 0) {
            return -1;
        }
        msg += n;
        len -= (size_t)n;
    }
    return 0;
}

static char *skip_spaces(char *s) {
    while (*s && isspace((unsigned char)*s)) {
        s++;
    }
    return s;
}

static int only_spaces(const char *s) {
    while (*s) {
        if (!isspace((unsigned char)*s)) {
            return 0;
        }
        s++;
    }
    return 1;
}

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

static void free_seed_list_local(struct seedFiles *head) {
    while (head) {
        struct seedFiles *next = head->next;
        free(head);
        head = next;
    }
}

static void free_leech_list_local(struct leechFiles *head) {
    while (head) {
        struct leechFiles *next = head->next;
        free(head);
        head = next;
    }
}

static void free_peer_local(struct peers *p) {
    if (p == NULL) {
        return;
    }
    free_seed_list_local(p->seedFiles);
    free_leech_list_local(p->leechFiles);
    free(p);
}

static int add_seed_node(struct seedFiles **head, const struct fileExist *meta) {
    struct seedFiles *node = calloc(1, sizeof(*node));
    if (node == NULL) {
        return -1;
    }

    node->meta = *meta;
    node->next = *head;
    node->prev = NULL;
    if (*head != NULL) {
        (*head)->prev = node;
    }
    *head = node;
    return 0;
}

static int add_leech_node(struct leechFiles **head, const char *key) {
    struct leechFiles *node = calloc(1, sizeof(*node));
    if (node == NULL) {
        return -1;
    }

    snprintf(node->key, sizeof(node->key), "%s", key);
    node->next = *head;
    node->prev = NULL;
    if (*head != NULL) {
        (*head)->prev = node;
    }
    *head = node;
    return 0;
}

static struct peers *find_peer_by_ip_and_listen(struct peers *head,
                                                struct in_addr addr,
                                                int listen_port) {
    for (struct peers *p = head; p != NULL; p = p->next) {
        if (p->addr.sin_addr.s_addr == addr.s_addr &&
            p->listenPort == listen_port) {
            return p;
        }
    }
    return NULL;
}

static int peer_has_key(const struct peers *p, const char *key) {
    for (const struct seedFiles *s = p->seedFiles; s != NULL; s = s->next) {
        if (strcmp(s->meta.key, key) == 0) {
            return 1;
        }
    }

    for (const struct leechFiles *l = p->leechFiles; l != NULL; l = l->next) {
        if (strcmp(l->key, key) == 0) {
            return 1;
        }
    }

    return 0;
}

static int seed_key_seen_before(struct peers *head,
                                struct peers *stop_peer,
                                const char *key) {
    for (struct peers *p = head; p != NULL && p != stop_peer; p = p->next) {
        for (struct seedFiles *s = p->seedFiles; s != NULL; s = s->next) {
            if (strcmp(s->meta.key, key) == 0) {
                return 1;
            }
        }
    }
    return 0;
}

static int parse_seed_section(const char *section, struct peers *p) {
    char local[MAX_BUF];
    char *pos;
    struct fileExist meta;
    int consumed = 0;

    if (strlen(section) >= sizeof(local)) {
        return -1;
    }

    snprintf(local, sizeof(local), "%s", section);
    pos = local;

    pos = skip_spaces(pos);
    if (*pos == '\0') {
        return 0; /* seed [] autorisé */
    }

    while (*pos) {
        pos = skip_spaces(pos);
        if (*pos == '\0') {
            break;
        }

        memset(&meta, 0, sizeof(meta));

        if (sscanf(pos, "%255s %u %u %32s%n",
                   meta.fileName,
                   &meta.length,
                   &meta.pieceSize,
                   meta.key,
                   &consumed) != 4) {
            return -1;
        }

        if (strchr(meta.fileName, ' ') != NULL) {
            return -1;
        }

        if (meta.length == 0) {
            return -1;
        }

        if (meta.pieceSize != FIXED_PIECE_SIZE) {
            return -1;
        }

        if (!is_valid_md5_32(meta.key)) {
            return -1;
        }

        if (add_seed_node(&p->seedFiles, &meta) < 0) {
            return -1;
        }

        pos += consumed;
        consumed = 0;
    }

    return 0;
}

static int parse_leech_section(const char *section, struct peers *p) {
    char local[MAX_BUF];
    char *pos;
    char key[MD5];
    int consumed = 0;

    if (strlen(section) >= sizeof(local)) {
        return -1;
    }

    snprintf(local, sizeof(local), "%s", section);
    pos = local;

    pos = skip_spaces(pos);
    if (*pos == '\0') {
        return 0; /* leech [] autorisé */
    }

    while (*pos) {
        pos = skip_spaces(pos);
        if (*pos == '\0') {
            break;
        }

        if (sscanf(pos, "%32s%n", key, &consumed) != 1) {
            return -1;
        }

        if (!is_valid_md5_32(key)) {
            return -1;
        }

        if (add_leech_node(&p->leechFiles, key) < 0) {
            return -1;
        }

        pos += consumed;
        consumed = 0;
    }

    return 0;
}

static int append_text(char *dst, size_t cap, size_t *off, const char *text) {
    int n;

    if (*off >= cap) {
        return -1;
    }

    n = snprintf(dst + *off, cap - *off, "%s", text);
    if (n < 0 || (size_t)n >= cap - *off) {
        return -1;
    }

    *off += (size_t)n;
    return 0;
}

static int append_fmt_file(char *dst, size_t cap, size_t *off,
                           const struct fileExist *meta, int first) {
    int n;

    if (*off >= cap) {
        return -1;
    }

    n = snprintf(dst + *off, cap - *off,
                 "%s%s %u %u %s",
                 first ? "" : " ",
                 meta->fileName,
                 meta->length,
                 meta->pieceSize,
                 meta->key);
    if (n < 0 || (size_t)n >= cap - *off) {
        return -1;
    }

    *off += (size_t)n;
    return 0;
}

static int append_fmt_peer(char *dst, size_t cap, size_t *off,
                           const char *ip, int port, int first) {
    int n;

    if (*off >= cap) {
        return -1;
    }

    n = snprintf(dst + *off, cap - *off,
                 "%s%s:%d",
                 first ? "" : " ",
                 ip,
                 port);
    if (n < 0 || (size_t)n >= cap - *off) {
        return -1;
    }

    *off += (size_t)n;
    return 0;
}

/* announce listen <Port> seed [ ... ] leech [ ... ] */
int handleAnnounce(struct tracker *t, int client_fd,
                   struct sockaddr_in client_addr, char *buf) {
    struct peers *new_peer = NULL;
    struct peers *old_peer = NULL;
    char *p = buf;
    char *seed_open;
    char *seed_close;
    char *leech_open;
    char *leech_close;
    char seed_section[MAX_BUF];
    char leech_section[MAX_BUF];
    char *endptr = NULL;
    long listen_port_long;

    if (t == NULL || buf == NULL) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    p = skip_spaces(p);

    if (strncmp(p, "announce", 8) != 0 || !isspace((unsigned char)p[8])) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }
    p += 8;
    p = skip_spaces(p);

    if (strncmp(p, "listen", 6) != 0 || !isspace((unsigned char)p[6])) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }
    p += 6;
    p = skip_spaces(p);

    listen_port_long = strtol(p, &endptr, 10);
    if (endptr == p || listen_port_long < 1 || listen_port_long > 65535) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }
    p = endptr;
    p = skip_spaces(p);

    if (strncmp(p, "seed", 4) != 0) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }
    p += 4;
    p = skip_spaces(p);

    if (*p != '[') {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }
    seed_open = p;
    seed_close = strchr(seed_open, ']');
    if (seed_close == NULL) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    if ((size_t)(seed_close - seed_open - 1) >= sizeof(seed_section)) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    memcpy(seed_section, seed_open + 1, (size_t)(seed_close - seed_open - 1));
    seed_section[seed_close - seed_open - 1] = '\0';

    p = seed_close + 1;
    p = skip_spaces(p);

    if (strncmp(p, "leech", 5) != 0) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }
    p += 5;
    p = skip_spaces(p);

    if (*p != '[') {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }
    leech_open = p;
    leech_close = strchr(leech_open, ']');
    if (leech_close == NULL) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    if ((size_t)(leech_close - leech_open - 1) >= sizeof(leech_section)) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    memcpy(leech_section, leech_open + 1, (size_t)(leech_close - leech_open - 1));
    leech_section[leech_close - leech_open - 1] = '\0';

    p = leech_close + 1;
    if (!only_spaces(p)) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    new_peer = calloc(1, sizeof(*new_peer));
    if (new_peer == NULL) {
        send_text(client_fd, "error internal\n");
        return 1;
    }

    new_peer->addr = client_addr;
    new_peer->listenPort = (int)listen_port_long;

    if (parse_seed_section(seed_section, new_peer) < 0 ||
        parse_leech_section(leech_section, new_peer) < 0) {
        free_peer_local(new_peer);
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    pthread_mutex_lock(&g_peers_mutex);

    old_peer = find_peer_by_ip_and_listen(t->peers,
                                          client_addr.sin_addr,
                                          new_peer->listenPort);
    if (old_peer != NULL) {
        removePeer(&t->peers, old_peer);
    }

    addPeer(&t->peers, new_peer);

    pthread_mutex_unlock(&g_peers_mutex);

    if (send_text(client_fd, "ok\n") < 0) {
        return 1;
    }

    return 0;
}

/* look [filename=xxx] */
int handleLook(struct tracker *t, int client_fd,
               struct sockaddr_in client_addr, char *buf) {
    char *p = buf;
    char *open;
    char *close;
    char criteria[MAX_BUF];
    char filename_filter[MAX_FILE_CHAR_NUM] = "";
    char reply[REPLY_BUF_SIZE];
    size_t off = 0;
    int first = 1;

    (void)client_addr;

    if (t == NULL || buf == NULL) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    p = skip_spaces(p);
    if (strncmp(p, "look", 4) != 0) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }
    p += 4;
    p = skip_spaces(p);

    if (*p != '[') {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    open = p;
    close = strchr(open, ']');
    if (close == NULL) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    if (!only_spaces(close + 1)) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    if ((size_t)(close - open - 1) >= sizeof(criteria)) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    memcpy(criteria, open + 1, (size_t)(close - open - 1));
    criteria[close - open - 1] = '\0';

    {
        char *q = skip_spaces(criteria);
        if (*q != '\0') {
            if (strncmp(q, "filename=", 9) != 0) {
                send_text(client_fd, "error bad_format\n");
                return 1;
            }

            q += 9;
            if (*q == '\0' || strchr(q, ' ') != NULL) {
                send_text(client_fd, "error bad_format\n");
                return 1;
            }

            snprintf(filename_filter, sizeof(filename_filter), "%s", q);
        }
    }

    if (append_text(reply, sizeof(reply), &off, "list [") < 0) {
        send_text(client_fd, "error internal\n");
        return 1;
    }

    pthread_mutex_lock(&g_peers_mutex);

    for (struct peers *peer = t->peers; peer != NULL; peer = peer->next) {
        for (struct seedFiles *seed = peer->seedFiles; seed != NULL; seed = seed->next) {
            if (filename_filter[0] != '\0' &&
                strcmp(seed->meta.fileName, filename_filter) != 0) {
                continue;
            }

            if (seed_key_seen_before(t->peers, peer, seed->meta.key)) {
                continue;
            }

            if (append_fmt_file(reply, sizeof(reply), &off, &seed->meta, first) < 0) {
                pthread_mutex_unlock(&g_peers_mutex);
                send_text(client_fd, "error internal\n");
                return 1;
            }
            first = 0;
        }
    }

    pthread_mutex_unlock(&g_peers_mutex);

    if (append_text(reply, sizeof(reply), &off, "]\n") < 0) {
        send_text(client_fd, "error internal\n");
        return 1;
    }

    if (send_text(client_fd, reply) < 0) {
        return 1;
    }

    return 0;
}

/* getfile <Key> */
int handleGetFile(struct tracker *t, int client_fd,
                  struct sockaddr_in client_addr, char *buf) {
    char *p = buf;
    char key[MD5];
    char *endptr = NULL;
    char reply[REPLY_BUF_SIZE];
    size_t off = 0;
    int first = 1;

    (void)client_addr;

    if (t == NULL || buf == NULL) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    p = skip_spaces(p);
    if (strncmp(p, "getfile", 7) != 0 || !isspace((unsigned char)p[7])) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }
    p += 7;
    p = skip_spaces(p);

    if (sscanf(p, "%32s", key) != 1) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    if (!is_valid_md5_32(key)) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    endptr = p + strlen(key);
    if (!only_spaces(endptr)) {
        send_text(client_fd, "error bad_format\n");
        return 1;
    }

    if (append_text(reply, sizeof(reply), &off, "peers ") < 0 ||
        append_text(reply, sizeof(reply), &off, key) < 0 ||
        append_text(reply, sizeof(reply), &off, " [") < 0) {
        send_text(client_fd, "error internal\n");
        return 1;
    }

    pthread_mutex_lock(&g_peers_mutex);

    for (struct peers *peer = t->peers; peer != NULL; peer = peer->next) {
        char ip[INET_ADDRSTRLEN];

        if (!peer_has_key(peer, key)) {
            continue;
        }

        if (inet_ntop(AF_INET, &peer->addr.sin_addr, ip, sizeof(ip)) == NULL) {
            pthread_mutex_unlock(&g_peers_mutex);
            send_text(client_fd, "error internal\n");
            return 1;
        }

        if (append_fmt_peer(reply, sizeof(reply), &off, ip, peer->listenPort, first) < 0) {
            pthread_mutex_unlock(&g_peers_mutex);
            send_text(client_fd, "error internal\n");
            return 1;
        }
        first = 0;
    }

    pthread_mutex_unlock(&g_peers_mutex);

    if (append_text(reply, sizeof(reply), &off, "]\n") < 0) {
        send_text(client_fd, "error internal\n");
        return 1;
    }

    if (send_text(client_fd, reply) < 0) {
        return 1;
    }

    return 0;
}
