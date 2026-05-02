#include "config.h"
#include "common.h"
#include <stdio.h>
#include <string.h>
#include <stdlib.h>

void loadConfig(const char *path, struct config *cfg) {
  /* valeurs par défaut */
  strncpy(cfg->address, "0.0.0.0", sizeof(cfg->address) - 1);
  cfg->port  = 12345;
  cfg->queue = 10;

  FILE *f = fopen(path, "r");
  if (!f) {
    LOG(YELLOW "[config]" RESET " '%s' not found, using defaults\n", path);
    return;
  }

  char line[256];
  while (fgets(line, sizeof(line), f)) {
    if (line[0] == '#' || line[0] == '\n') continue;

        
        
    char key[64], val[128];
    if (sscanf(line, " %63[^=] = %127[^\n]", key, val) != 2) continue;

    if (strcmp(key, "tracker-address ") == 0) {
      strncpy(cfg->address, val, sizeof(cfg->address) - 1);
#ifdef DEBUG
      LOG(GREEN "[config]" RESET " set address=" YELLOW "%s" RESET "\n", cfg->address);
#endif
    } else if (strcmp(key, "tracker-port ")    == 0) {
      cfg->port  = atoi(val);
#ifdef DEBUG
      LOG(GREEN "[config]" RESET " set port=" YELLOW "%d" RESET "\n", cfg->port);
#endif
    } else if (strcmp(key, "tracker-queue ")   == 0) {
      cfg->queue = atoi(val);
#ifdef DEBUG
      LOG(GREEN "[config]" RESET " set queue=" YELLOW "%d" RESET "\n", cfg->queue);
#endif
    }
  }
  fclose(f);
  LOG(GREEN "[config]" RESET " loaded from " YELLOW "%s" RESET
      " → port=" YELLOW "%d" RESET " ip=" YELLOW "%s" RESET "\n",
      path, cfg->port, cfg->address);
}
