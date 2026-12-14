#include "crossroad.h"
#include "net.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #x); exit(1); } } while (0)

static int Loopback(struct sockaddr_in *address) {
  CHECK(NetAddress(address, "127.0.0.1", "1"));
  address->sin_port = 0;
  int fd = NetOpen(address);
  if (fd < 0)
    perror("NetOpen(loopback)");
  CHECK(fd >= 0);
  int flags = fcntl(fd, F_GETFL), descriptors = fcntl(fd, F_GETFD);
  CHECK(flags >= 0 && (flags & O_NONBLOCK) && descriptors >= 0 &&
        (descriptors & FD_CLOEXEC));
  socklen_t size = sizeof(*address);
  CHECK(getsockname(fd, (struct sockaddr *)address, &size) == 0 &&
        size == sizeof(*address) && address->sin_port);
  return fd;
}

static void Readable(int fd) {
  struct pollfd read = {.fd = fd, .events = POLLIN};
  uint64_t now;
  CHECK(NetNow(&now));
  CHECK(NetWait(&read, 1, now + 1000 * NS) == 1 && (read.revents & POLLIN));
}

int main(void) {
  struct sockaddr_in server, client;
  CHECK(!NetAddress(&server, "127.0.0.1", "65536") && errno == EINVAL);
  CHECK(!NetAddress(&server, "127.0.0.1", "0"));
  CHECK(!NetAddress(&server, "127.0.0.1", "-1"));
  CHECK(!NetAddress(&server, "::1", "9"));
  CHECK(NetAddress(&server, "127.0.0.1", "65535"));
  CHECK(ntohs(server.sin_port) == 65535);
  int receiver = Loopback(&server), sender = Loopback(&client);
  CHECK(!NetSameAddress(&server, &client));
  CHECK(NetOpen(&server) < 0 && errno == EADDRINUSE);

  Datagram packet;
  struct pollfd ready = {.fd = receiver, .events = POLLIN};
  uint64_t now, after;
  CHECK(NetReceive(receiver, &packet) == NET_AGAIN && !packet.size);
  CHECK(NetNow(&now) && NetWait(&ready, 1, now + 2 * NS) == 0);
  CHECK(NetNow(&after) && after >= now + 2 * NS);

  char data[NET_DATAGRAM_SIZE + 1];
  memset(data, 'x', sizeof(data));
  CHECK(NetSend(sender, &server, data, sizeof(data)) == NET_ERROR &&
        errno == EMSGSIZE);
  CHECK(NetSend(sender, &server, data, 0) == NET_ERROR && errno == EMSGSIZE);
  CHECK(NetSend(sender, &server, data, NET_DATAGRAM_SIZE) == NET_OK);
  Readable(receiver);
  CHECK(NetReceive(receiver, &packet) == NET_OK &&
        packet.size == NET_DATAGRAM_SIZE);
  CHECK(NetSameAddress(&packet.peer, &client) &&
        memcmp(packet.data, data, packet.size) == 0);

  CHECK(sendto(sender, data, sizeof(data), 0, (const struct sockaddr *)&server,
               sizeof(server)) == (ssize_t)sizeof(data));
  Readable(receiver);
  CHECK(NetReceive(receiver, &packet) == NET_DROPPED && !packet.size);
  CHECK(sendto(sender, data, 0, 0, (const struct sockaddr *)&server,
               sizeof(server)) == 0);
  Readable(receiver);
  CHECK(NetReceive(receiver, &packet) == NET_DROPPED && !packet.size);

  CHECK(NetSend(sender, &server, "request", 7) == NET_OK);
  Readable(receiver);
  CHECK(NetReceive(receiver, &packet) == NET_OK && packet.size == 7 &&
        memcmp(packet.data, "request", 7) == 0);
  CHECK(NetSend(receiver, &packet.peer, "reply", 5) == NET_OK);
  Readable(sender);
  CHECK(NetReceive(sender, &packet) == NET_OK && packet.size == 5 &&
        memcmp(packet.data, "reply", 5) == 0 &&
        NetSameAddress(&packet.peer, &server));
  CHECK(close(sender) == 0 && close(receiver) == 0);

  CHECK(NetSignals() && raise(SIGTERM) == 0);
  CHECK(NetNow(&now));
  CHECK(NetWait(NULL, 0, now + 250 * NS) == -1 && errno == EINTR);
  CHECK(raise(SIGINT) == 0 && interrupted == SIGTERM);
  return 0;
}
