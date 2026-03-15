#ifndef _PEERS_H_
#define _PEERS_H_

struct fileExist;
struct peers;
void addPeer(struct peers *peers, struct peers *peer);
void removePeer(struct peers *peers);

#endif
