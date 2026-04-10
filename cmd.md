# Tracker-Peer
## Announonce
**Peer:** `announce listen 2222 seed [file_a.dat 2097152 1024 8905e92afeb80fc7722ec89eb0bf0966 file_b.dat 3145728 1024 330a57722ec8b0bf09669a2b35f88e9e]`
**Tracker:** `OK`
## look
**Peer:** `look [filename=file_a.dat filesize>1048576]`
**Tracker:** `list [file_a.dat 2097152 1024 8905e92afeb80fc7722ec89eb0bf0966]`
## getfile
**Peer:** `getfile 8905e92afeb80fc7722ec89eb0bf0966`
**Tracker:** `peers 8905e92afeb80fc7722ec89eb0bf0966 [1.1.1.2:2222 1.1.1.3:3333]`

# Peer-Peer
## interested
**Peer:** `interested 8905e92afeb80fc7722ec89eb0bf0966`
**Peer:** `have 8905e92afeb80fc7722ec89eb0bf0966 %buffermap%`
## getpieces(Message Framing)
**Peer:** `getpieces 8905e92afeb80fc7722ec89eb0bf0966 [3 5 7 8 9]`
**Peer:** `data 8905e92afeb80fc7722ec89eb0bf0966 [3 1024 5 1024 7 1024]\n`: Header
+ payload binaire: `DSFAQGDZQSDGqsdfgzqfg qdf___<c’est-à-dire 3072 octets de données binaires>`
## 
