#ifndef SHUTDOWN_H
#define SHUTDOWN_H

#include "protocol.h"

#define STOP_RETRY (100 * NS)
#define STOP_BUDGET (1000 * NS)

typedef bool (*ShutdownPacket)(void *context, const Datagram *packet,
                               uint64_t now);

// Подтверждаем повторный STOP в пределах одного общего срока клиента.
bool ConfirmStop(int fd, const struct sockaddr_in *server,
                 const Message *notice, ShutdownPacket receive, void *context);
bool PrintStop(const StopNotice *notice);
int StopStatus(Stop reason, unsigned signo);

#endif
