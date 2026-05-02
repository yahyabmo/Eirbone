#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include "common.h"

#define MAX_BUF 4096

int main(int argc, char *argv[]) {
    if (argc < 3) {
        fprintf(stderr, "usage: %s <tracker_ip> <tracker_port>\n", argv[0]);
        return 1;
    }

    /* ── connexion TCP vers le tracker ── */
    int sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) {
      perror("socket");
      return 1;
    }

    struct sockaddr_in tracker_addr;
    tracker_addr.sin_family = AF_INET;
    tracker_addr.sin_port   = htons(atoi(argv[2]));
    inet_pton(AF_INET, argv[1], &tracker_addr.sin_addr);

    if (connect(sockfd, (struct sockaddr *)&tracker_addr, sizeof(tracker_addr)) < 0) {
      perror("connect");
        return 1;
    }
    fprintf(stderr, BLUE "[peer]" RESET " connected to tracker " YELLOW "%s:%s" RESET "\n", argv[1], argv[2]);

    /* ── construction du message announce ── */
    char msg[MAX_BUF];
    snprintf(msg, sizeof(msg),
        "announce listen 2222 "
        "seed [file.dat 2097152 1024 8905e92afeb80fc7722ec89eb0bf0966] "
        "leech []\n");

    fprintf(stderr, BLUE "[peer]" RESET " send: " YELLOW "%s" RESET, msg);

    /* ── envoi ── */
    write(sockfd, msg, strlen(msg));

    /* ── lecture de la réponse ── */
    char response[MAX_BUF] = {0};
    int  n = read(sockfd, response, MAX_BUF - 1);
    if (n > 0) {
        response[n] = '\0';
        fprintf(stderr, BLUE "[peer]" RESET " tracker response: " YELLOW "%s" RESET, response);
    }

    close(sockfd);
    return 0;
}
