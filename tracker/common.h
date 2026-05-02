#ifndef _COMMON_H_
#define _COMMON_H_

#include <netinet/in.h>
#include "log.h"

/* ===========================================================================
 * Constantes et macros communes au tracker
 * ===========================================================================
 * Ce header est inclus par à peu près tous les modules du tracker. Il
 * contient les constantes de protocole, les couleurs ANSI pour les logs,
 * et la macro LOG.
 *
 * Anciennement nommé peers.h, renommé en common.h pour refléter sa vraie
 * raison d'être (constantes communes, pas définitions de la struct peers
 * qui n'existe plus depuis le passage aux hashtables).
 * ========================================================================== */

#define MD5                33   /* taille buffer pour clé MD5 (32 chars + '\0') */
#define MAX_FILE_CHAR_NUM  256  /* taille max d'un nom de fichier */
#define MAX_BUF            4096 /* taille max d'un buffer de parsing local */

/* Couleurs ANSI pour logs lisibles en terminal. */
#define RESET   "\033[0m"
#define RED     "\033[31m"
#define GREEN   "\033[32m"
#define YELLOW  "\033[33m"
#define BLUE    "\033[34m"

/* Verbosité globale (définie dans tracker.c, lue par tous les modules). */
extern int verbose;

/* Macro de log : écrit toujours dans le fichier ; le filtrage terminal
 * verbose est géré par log.c. */
#define LOG(fmt, ...) \
    do { \
        logMsg(fmt, ##__VA_ARGS__); \
    } while (0)

#endif /* _COMMON_H_ */
