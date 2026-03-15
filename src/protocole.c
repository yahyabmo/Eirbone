#include "peers.h"
#include "tracker.h"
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
}

static void addLeech(struct leechFiles **head, const char *key) {
    struct leechFiles *node = calloc(1, sizeof(struct leechFiles));
    strncpy(node->key, key, MD5 - 1);
    node->next = *head;
    if (*head) (*head)->prev = node;
    *head = node;
}


/* announce listen <Port> seed [<FileName> <Length> <PieceSize> <Key>,...] leech [<Key>,...] */
void handleAnnounce(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf) {

    struct peers *p = calloc(1, sizeof(struct peers));
    p->acceptfd = client_fd;
    p->addr     = client_addr;

    /* ── port d'écoute ── */
    if (sscanf(buf, "announce listen %d", &p->listenPort) != 1) {
        write(client_fd, "error bad_format\n", 17);
        free(p);
        return;
    }

    /* ── section seed ── */
    char *s = strstr(buf, "seed [");
    if (s) {
        s += 6;
        char *end = strchr(s, ']');
        if (!end) { write(client_fd, "error bad_format\n", 17); free(p); return; }

        char section[MAX_BUF];
        strncpy(section, s, end - s);
        section[end - s] = '\0';

        struct fileExist meta;
        char *pos = section;
        int   consumed = 0;

        while (sscanf(pos, "%255s %u %u %32s%n",
                      meta.fileName, &meta.length,
                      &meta.pieceSize, meta.key,
                      &consumed) == 4) {
            addSeed(&p->seedFiles, meta);
            pos += consumed;
            consumed = 0;
        }
    }

    /* ── section leech ── */
    char *l = strstr(buf, "leech [");
    if (l) {
        l += 7;
        char *end = strchr(l, ']');
        if (!end) { write(client_fd, "error bad_format\n", 17); free(p); return; }

        char section[MAX_BUF];
        strncpy(section, l, end - l);
        section[end - l] = '\0';

        char  key[MD5];
        char *pos = section;
        int   consumed = 0;

        while (sscanf(pos, "%32s%n", key, &consumed) == 1) {
            addLeech(&p->leechFiles, key);
            pos += consumed;
            consumed = 0;
        }
    }

    addPeer(&t->peers, p);
    write(client_fd, "Announce " GREEN "OK\n" RESET, strlen("Announce " GREEN "OK\n" RESET));
}
