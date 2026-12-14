#include "shutdown.h"
#include <errno.h>
#include <stdio.h>
#include <unistd.h>

bool ConfirmStop(int fd, const struct sockaddr_in *server,
                 const Message *notice, ShutdownPacket receive, void *context) {
  Message ack = {.type = STOP_ACK,
                 .epoch = notice->epoch,
                 .session = notice->session,
                 .nonce = notice->nonce};
  (void)ProtocolSend(fd, server, &ack);
  uint64_t now;
  if (!NetNow(&now))
    return false;
  uint64_t until = now + 4 * STOP_RETRY;
  struct pollfd ready = {.fd = fd, .events = POLLIN};
  while (!interrupted) {
    if (!NetNow(&now))
      return false;
    if (now >= until)
      break;
    int result = NetWait(&ready, 1, until);
    if (result < 0 && errno == EINTR)
      continue;
    if (result <= 0 || !(ready.revents & POLLIN))
      break;
    Datagram packet;
    NetResult received = NetReceive(fd, &packet);
    if (received == NET_ERROR)
      break;
    if (received != NET_OK || !NetSameAddress(&packet.peer, server))
      continue;
    Message repeated;
    if (ProtocolDecode(&repeated, packet.data, packet.size) &&
        repeated.type == STOP_NOTICE && repeated.epoch == ack.epoch &&
        repeated.session == ack.session && repeated.nonce == ack.nonce) {
      (void)ProtocolSend(fd, server, &ack);
    } else if (receive && !receive(context, &packet, now)) {
      return false;
    }
  }
  return true;
}

bool PrintStop(const StopNotice *notice) {
  char line[128];
  int n = snprintf(line, sizeof(line), "STOP причина=%u сигнал=%u\n",
                   (unsigned)notice->reason, notice->signo);
  return n > 0 && (size_t)n < sizeof(line) && WriteText(STDOUT_FILENO, line);
}

int StopStatus(Stop reason, unsigned signo) {
  switch (reason) {
  case PERIOD:
  case TARGET:
    return 0;
  case SIGNAL:
    return 128 + (int)signo;
  case UNREACHABLE:
    return 3;
  case RUNNING:
  case ERROR:
    return 1;
  }
  return 1;
}
