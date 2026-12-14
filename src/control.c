#include "protocol.h"
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#define RETRY (100 * NS)
#define TIMEOUT (1500 * NS)

static bool Command(ControlCommand *command, int argc, char **argv) {
  if (argc == 3 && !strcmp(argv[2], "list")) {
    command->action = CTL_LIST;
  } else if (argc == 4 && (!strcmp(argv[2], "off") || !strcmp(argv[2], "on")) &&
             ValidName(argv[3])) {
    command->action = !strcmp(argv[2], "off") ? CTL_OFF : CTL_ON;
    strcpy(command->stream, argv[3]);
  } else if (argc == 4 && !strcmp(argv[2], "unwatch") &&
             Number(argv[3], UINT64_MAX, &command->nonce) && command->nonce) {
    command->action = CTL_UNWATCH;
  } else {
    return false;
  }
  return true;
}

static int Exchange(int fd, const struct sockaddr_in *server,
                    ControlCommand *command) {
  uint64_t start;
  if (!NetNow(&start))
    return -1;
  command->request = (start ^ ((uint64_t)getpid() << 32)) | 1;
  uint64_t until = start + TIMEOUT, next = start;
  struct pollfd ready = {.fd = fd, .events = POLLIN};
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
    int result = NetWait(&ready, 1, until < next ? until : next);
    if (result < 0 && errno != EINTR)
      return -1;
    if (result <= 0)
      continue;
    if (ready.revents & (POLLERR | POLLHUP | POLLNVAL)) {
      errno = EIO;
      return -1;
    }
    Datagram packet;
    NetResult received = NetReceive(fd, &packet);
    if (received == NET_ERROR)
      return -1;
    ControlReply reply;
    if (received == NET_OK && NetSameAddress(&packet.peer, server) &&
        ControlDecodeReply(&reply, &packet) &&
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
  if (!Command(&command, argc, argv) ||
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
