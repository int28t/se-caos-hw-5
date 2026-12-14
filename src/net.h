#ifndef NET_H
#define NET_H

#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define NET_DATAGRAM_SIZE 1024

typedef enum NetResult { NET_OK, NET_AGAIN, NET_DROPPED, NET_ERROR } NetResult;
typedef struct Datagram {
  struct sockaddr_in peer;
  size_t size;
  char data[NET_DATAGRAM_SIZE];
} Datagram;

bool NetAddress(struct sockaddr_in *address, const char *ip, const char *port);
bool NetSameAddress(const struct sockaddr_in *a, const struct sockaddr_in *b);
// Если адрес задан, сокет привязывается к нему. Дескриптор закрывает
// вызывающий.
int NetOpen(const struct sockaddr_in *local);
NetResult NetSend(int fd, const struct sockaddr_in *peer, const char *data,
                  size_t size);
// NET_DROPPED означает, что пустая или усечённая датаграмма уже снята с сокета.
NetResult NetReceive(int fd, Datagram *packet);
NetResult NetReadPeer(int fd, const struct sockaddr_in *peer, Datagram *packet,
                      uint64_t deadline);
bool NetNow(uint64_t *now);
extern volatile sig_atomic_t interrupted;
bool NetSignals(void);
int NetConsole(int *flags, uint64_t *now, uint64_t *nonce);
int NetConsoleClose(int fd, int flags, int status);
// Срок в наносекундах монотонных часов. EINTR возвращается вызывающему циклу.
int NetWait(struct pollfd *fds, nfds_t count, uint64_t deadline,
            bool interruptible);

#endif
