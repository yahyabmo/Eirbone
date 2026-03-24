#include "peers.h"
#include "tracker.h"
#include "protocole.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>

static void addSeed(struct seedFiles **head, struct fileExist meta) {
  struct seedFiles *node = calloc(1, sizeof(struct seedFiles));
  node->meta = meta;
  node->next = *head;
  if (*head) (*head)->prev = node;
  *head = node;
#ifdef DEBUG
  LOG(GREEN "[protocole]" RESET " addSeed " YELLOW "file=%s" RESET " " YELLOW "key=%s" RESET " " YELLOW "length=%u" RESET "\n",
      meta.fileName, meta.key, meta.length);
#endif
}

static void addLeech(struct leechFiles **head, const char *key) {
  struct leechFiles *node = calloc(1, sizeof(struct leechFiles));
  strncpy(node->key, key, MD5 - 1);
  node->next = *head;
  if (*head) (*head)->prev = node;
  *head = node;
#ifdef DEBUG
  LOG(GREEN "[protocole]" RESET " addLeech " YELLOW "key=%s" RESET "\n", key);
#endif
}

/* announce listen <Port> seed [<FileName> <Length> <PieceSize> <Key>,...] leech [<Key>,...] */
int handleAnnounce(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf) {
  LOG(GREEN "[protocole]" RESET " handleAnnounce begin " YELLOW "fd=%d" RESET "\n", client_fd);

  struct peers *p = calloc(1, sizeof(struct peers));
  if (!p) {
    LOG(RED "[protocole]" RESET " handleAnnounce calloc peer failed " YELLOW "fd=%d" RESET "\n", client_fd);
    write(client_fd, "error internal\n", 15);
    return 1;
  }

  p->acceptfd = client_fd;
  p->addr     = client_addr;

  /* port d'écoute */
  if (sscanf(buf, "announce listen %d", &p->listenPort) != 1) {
    LOG(RED "[protocole]" RESET " handleAnnounce bad_format: missing listen port " YELLOW "fd=%d" RESET "\n", client_fd);
    write(client_fd, "error bad_format\n", 17);
    free(p);
    return 1;
  }

  LOG(GREEN "[protocole]" RESET " handleAnnounce " YELLOW "listenPort=%d" RESET " " YELLOW "fd=%d" RESET "\n",
      p->listenPort, client_fd);

  /* section seed */
  char *s = strstr(buf, "seed [");
  if (s) {
    s += 6;
    char *end = strchr(s, ']');
    if (!end || (size_t)(end - s) >= MAX_BUF) {
      LOG(RED "[protocole]" RESET " handleAnnounce bad_format in seed section " YELLOW "fd=%d" RESET "\n", client_fd);
      write(client_fd, "error bad_format\n", 17);
      free(p);
      return 1;
    }

    char section[MAX_BUF];
    strncpy(section, s, (size_t)(end - s));
    section[end - s] = '\0';

    struct fileExist meta;
    char *pos = section;
    int consumed = 0;
    int seed_count = 0;

    while (sscanf(pos, "%255s %u %u %32s%n",
                  meta.fileName,
                  &meta.length,
                  &meta.pieceSize,
                  meta.key,
                  &consumed) == 4) {
      addSeed(&p->seedFiles, meta);
      pos += consumed;
      consumed = 0;
      seed_count++;
    }
    LOG(GREEN "[protocole]" RESET " handleAnnounce parsed seed section " YELLOW "count=%d" RESET " " YELLOW "fd=%d" RESET "\n",
        seed_count, client_fd);
  }

  /* section leech */
  char *l = strstr(buf, "leech [");
  if (l) {
    l += 7;
    char *end = strchr(l, ']');
    if (!end || (size_t)(end - l) >= MAX_BUF) {
      LOG(RED "[protocole]" RESET " handleAnnounce bad_format in leech section " YELLOW "fd=%d" RESET "\n", client_fd);
      write(client_fd, "error bad_format\n", 17);
      free(p);
      return 1;
    }

    char section[MAX_BUF];
    strncpy(section, l, (size_t)(end - l));
    section[end - l] = '\0';

    char key[MD5];
    char *pos = section;
    int consumed = 0;
    int leech_count = 0;

    while (sscanf(pos, "%32s%n", key, &consumed) == 1) {
      addLeech(&p->leechFiles, key);
      pos += consumed;
      consumed = 0;
      leech_count++;
    }
    LOG(GREEN "[protocole]" RESET " handleAnnounce parsed leech section " YELLOW "count=%d" RESET " " YELLOW "fd=%d" RESET "\n",
        leech_count, client_fd);
  }

  pthread_mutex_lock(&g_peers_mutex);
  addPeer(&t->peers, p);
  pthread_mutex_unlock(&g_peers_mutex);

  LOG(GREEN "[protocole]" RESET " handleAnnounce ok peer registered " YELLOW "fd=%d" RESET " " YELLOW "port=%d" RESET "\n",
      client_fd, p->listenPort);
  write(client_fd, "ok\n", 3);
  return 0;
}
