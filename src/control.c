#include "protocol.h"
#include <errno.h>
#include <stdio.h>
#include <unistd.h>

#define RETRY (100 * NS)
#define TIMEOUT (1500 * NS)

static int Exchange(int fd, const struct sockaddr_in *server,
                    ControlCommand *command) {
  uint64_t start;
  if (!NetNow(&start))
    return -1;
  command->request = (start ^ ((uint64_t)getpid() << 32)) | 1;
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
      if (ControlSend(fd, server, command) == NET_ERROR)
        return -1;
      next = now + RETRY;
    }
    Datagram packet;
    NetResult received =
        NetReadPeer(fd, server, &packet, until < next ? until : next);
    if (received == NET_ERROR)
      return -1;
    ControlReply reply;
    if (received == NET_OK && ControlDecodeReply(&reply, &packet) &&
        reply.request == command->request) {
      int output = reply.failed ? STDERR_FILENO : STDOUT_FILENO;
      if (!WriteText(output, reply.text) || !WriteText(output, "\n"))
        return -1;
      return reply.failed ? 1 : 0;
    }
  }
  return 128 + (int)interrupted;
}

int main(int argc, char **argv) {
  ControlCommand command = {0};
  struct sockaddr_in server;
  if ((argc != 3 && argc != 4) ||
      !ControlParse(&command, argv[2], argc == 4 ? argv[3] : NULL) ||
      !NetAddress(&server, "127.0.0.1", argv[1])) {
    fprintf(stderr, "Использование: crossroad_ctl PORT list | off STREAM | on "
                    "STREAM | unwatch ID\n");
    return 2;
  }
  if (!NetSignals()) {
    perror("Инициализация управления");
    return 1;
  }
  int fd = NetOpen(NULL);
  if (fd < 0) {
    perror("Открытие UDP-сокета");
    return 1;
  }
  int status = Exchange(fd, &server, &command);
  if (status < 0) {
    perror("Команда управления");
    status = 1;
  }
  if (close(fd) < 0 && !status)
    status = 1;
  return status;
}
