#ifndef _LOG_H_
#define _LOG_H_

void logInit(const char *path);
void logClose(void);
void logMsg(const char *fmt, ...);  /* toujours écrit dans le fichier */
void logSetVerbose(int enabled);

#endif
