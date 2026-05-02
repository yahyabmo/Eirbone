#ifndef _PROTOCOLE_H_
#define _PROTOCOLE_H_

#include "tracker.h"

// Codes de retour des handlers
// 0: success
// 1: message malformé (parsing échoué). Le caller doit incrémenter le bad_streak déconnexion à 3 erreurs consécutives
// 2: commande non reconnue / non implémentée. Le caller ne touche pas au bad_streak, ignore silencieusement

int handleAnnounce(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf);

int handleLook(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf);

int handleGetFile(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf);

int handleUpdate(struct tracker *t, int client_fd, struct sockaddr_in client_addr, char *buf);

/* Après handleAnnounce réussi, retourne le peer_entry correspondant.
 * Doit être appelé sous g_peers_mutex. */
struct peer_entry *protocole_lookup_peer_by_addr(struct tracker *t, struct in_addr addr);

#endif
