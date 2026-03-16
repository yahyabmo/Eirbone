#include "peers.h"
#include <netinet/in.h>
#include "tracker.h"
#include <arpa/inet.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include "protocole.h"
#include "config.h"

#define QEUEL 90

int verbose = 1;

/* Connexion TCP */
struct tracker tracker;

void StartConnexion(struct config *cfg) {
    int err;
    tracker.addr.sin_family = AF_INET;
    tracker.addr.sin_port   = htons(cfg->port);
    inet_pton(AF_INET, cfg->address, &tracker.addr.sin_addr);

    tracker.sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (tracker.sockfd < 0) {
      perror("socket");
      exit(1);
    }
    // socket passe to TIME_WAIT port still occupied by the system, to solve that: SO_REUSEADDR
    int opt = 1;
    setsockopt(tracker.sockfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    
    err = bind(tracker.sockfd, (struct sockaddr *)&tracker.addr, sizeof(tracker.addr));
    if (err == -1) {
      perror("bind");
      exit(1);
    }

    err = listen(tracker.sockfd, cfg->queue);
    if (err == -1) {
      perror("listen");
      exit(1);
    }

    LOG(BLUE "[tracker]" RESET " listening on port " YELLOW "%d" RESET " ip " YELLOW "%s" RESET "\n", cfg->port, cfg->address);
}

void CloseConnection(){
  close(tracker.sockfd);
  LOG(BLUE "[Close Connexion]" RESET " The tracker is offline now\n");
}


void process(int client_fd, struct sockaddr_in client_addr, char *buf) {
  char command[32] = {0};
  sscanf(buf, "%31s", command);
  
  LOG(BLUE "[Processing cmd]" RESET " command " YELLOW "%s" RESET " for client with port " YELLOW "%d " RESET " with ip " YELLOW "%s" RESET "\n", command, ntohs(client_addr.sin_port), inet_ntoa(client_addr.sin_addr));
  
  if (strcmp(command, "announce") == 0)
    handleAnnounce(&tracker, client_fd, client_addr, buf);
  else
   fprintf(stderr, BLUE "[Processing]" RESET " ignored command: " YELLOW "%s" RESET "\n", command);
}


#include <signal.h>
void onSignal(int sig) {
  (void)sig;
  LOG("\n" BLUE "[Receive Sig]" RESET " Closing....\n");
  CloseConnection();
  exit(0);
}

// first arg is port number (to define later a default value)
int main(int argc, char *argv[]){
  const char *config_path = DEFAULT_CONFIG;
  for (int i = 1; i < argc; i++) {
        if      (strcmp(argv[i], "-v") == 0)
            verbose = 1;
        else if (strcmp(argv[i], "-c") == 0 && i + 1 < argc)
            config_path = argv[++i];
    }
  
  signal(SIGINT,  onSignal);
  signal(SIGTERM, onSignal);

  logInit("tracker.log");

  struct config cfg;
  loadConfig(config_path, &cfg);
  StartConnexion(&cfg);


  // The idea here is that for each accept we create a thread to traite the command
  while(1){
    struct sockaddr_in client_addr;
    socklen_t len = sizeof(client_addr);
    int client_fd = accept(tracker.sockfd, (struct sockaddr *)&client_addr, &len);
    LOG(BLUE "[Accept Connection]" RESET " client with port " YELLOW "%d" RESET " with ip " YELLOW "%s" RESET "\n", ntohs(client_addr.sin_port), inet_ntoa(client_addr.sin_addr));
    if (client_fd < 0) {
      perror("accept");
      continue;
    }
    char buf[MAX_BUF] = {0};
    int  n = read(client_fd, buf, MAX_BUF - 1);
    if (n > 0) {
      buf[n] = '\0';
      process(client_fd, client_addr, buf);
    }
    close(client_fd);

  }
  return 0;
}
