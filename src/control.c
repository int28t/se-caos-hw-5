#include "protocol.h"
#include <errno.h>
#include <stdio.h>
#include <unistd.h>

#define RETRY (100 * NS)
#define TIMEOUT (1500 * NS)

static int Exchange(int fd, const struct sockaddr_in *server,
                    const Message *command, uint64_t start) {
  uint64_t until = start + TIMEOUT, next = start;
  while (!interrupted) {
    uint64_t now;
    if (!NetNow(&now))
      return -1;
    if (now >= until) {
      errno = ETIMEDOUT;
      return -1;
    }
    if (now >= next) {
      if (ProtocolSend(fd, server, command) == NET_ERROR)
        return -1;
      next = now + RETRY;
    }
    Datagram packet;
    NetResult received =
        NetReadPeer(fd, server, &packet, until < next ? until : next);
    if (received == NET_ERROR)
      return -1;
    Message reply;
    if (received == NET_OK &&
        ProtocolDecode(&reply, packet.data, packet.size) &&
        reply.type == ADMIN_REPLY && reply.request == command->request) {
      const ControlReply *result = &reply.body.control;
      int output = result->failed ? STDERR_FILENO : STDOUT_FILENO;
      if (!WriteText(output, result->text) || !WriteText(output, "\n"))
        return -1;
      return result->failed ? 1 : 0;
    }
  }
  return 128 + (int)interrupted;
}

int main(int argc, char **argv) {
  Message command = {.type = ADMIN_REQUEST};
  struct sockaddr_in server;
  if ((argc != 3 && argc != 4) ||
      !ControlParse(&command.body.command, argv[2],
                    argc == 4 ? argv[3] : NULL) ||
      !NetAddress(&server, "127.0.0.1", argv[1])) {
    fprintf(stderr, "Использование: crossroad_ctl PORT list | off STREAM | on "
                    "STREAM | unwatch ID\n");
    return 2;
  }
  uint64_t start;
  int flags;
  int fd = NetConsole(&flags, &start, &command.request);
  if (fd < 0) {
    perror("Инициализация управления");
    return 1;
  }
  int status = Exchange(fd, &server, &command, start);
  if (status < 0) {
    perror("Команда управления");
    status = 1;
  }
  return NetConsoleClose(fd, flags, status);
}
