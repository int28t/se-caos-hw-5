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

int main(void) {
  struct sockaddr_in address;
  CHECK(!NetAddress(&address, "127.0.0.1", "65536"));
  CHECK(!NetAddress(&address, "127.0.0.1", "0"));
  CHECK(!NetAddress(&address, "::1", "9"));
  CHECK(NetAddress(&address, "127.0.0.1", "65535"));
  address.sin_port = 0;
  int fd = NetOpen(&address), sender = NetOpen(NULL);
  CHECK(fd >= 0 && sender >= 0 && (fcntl(fd, F_GETFL) & O_NONBLOCK));
  CHECK(fcntl(fd, F_GETFD) == FD_CLOEXEC);
  socklen_t length = sizeof(address);
  CHECK(getsockname(fd, (struct sockaddr *)&address, &length) == 0);
  CHECK(NetOpen(&address) < 0 && errno == EADDRINUSE);
  Datagram packet;
  uint64_t now;
  CHECK(NetReceive(fd, &packet) == NET_AGAIN && NetNow(&now));
  CHECK(NetWait(NULL, 0, now + NS, true) == 0);
  char payload[NET_DATAGRAM_SIZE + 1];
  memset(payload, 'x', sizeof(payload));
  CHECK(NetSend(sender, &address, payload, sizeof(payload)) == NET_ERROR);
  const size_t sizes[] = {NET_DATAGRAM_SIZE, sizeof(payload), 0};
  for (size_t i = 0; i < sizeof(sizes) / sizeof(*sizes); ++i) {
    CHECK(sendto(sender, payload, sizes[i], 0,
                 (const struct sockaddr *)&address,
                 length) == (ssize_t)sizes[i]);
    struct pollfd ready = {.fd = fd, .events = POLLIN};
    CHECK(NetNow(&now) && NetWait(&ready, 1, now + 1000 * NS, true) == 1);
    if (i == 0) {
      CHECK(NetReceive(fd, &packet) == NET_OK && packet.size == sizes[i]);
      CHECK(memcmp(packet.data, payload, packet.size) == 0);
    } else {
      CHECK(NetReceive(fd, &packet) == NET_DROPPED && !packet.size);
    }
  }
  CHECK(close(sender) == 0 && close(fd) == 0);
  CHECK(NetSignals() && raise(SIGTERM) == 0);
  CHECK(NetNow(&now) && NetWait(NULL, 0, now + 250 * NS, true) == -1 &&
        errno == EINTR);
  CHECK(raise(SIGINT) == 0 && interrupted == SIGTERM);
  return 0;
}
