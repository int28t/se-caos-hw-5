#include "shutdown.h"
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
  while (!interrupted) {
    if (!NetNow(&now))
      return false;
    if (now >= until)
      break;
    Datagram packet;
    NetResult result = NetReadPeer(fd, server, &packet, until);
    if (result == NET_ERROR)
      break;
    if (result != NET_OK)
      continue;
    Message repeated;
    if (!ProtocolDecode(&repeated, packet.data, packet.size))
      continue;
    if (repeated.type == STOP_NOTICE && repeated.epoch == ack.epoch &&
        repeated.session == ack.session && repeated.nonce == ack.nonce) {
      (void)ProtocolSend(fd, server, &ack);
    } else if (receive && !receive(context, &repeated, now)) {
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
