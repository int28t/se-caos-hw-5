#ifndef PROTOCOL_H
#define PROTOCOL_H

#include "crossroad.h"
#include "net.h"

typedef enum MessageType {
  HELLO,
  WELCOME,
  ARRIVE,
  RESULT,
  REJECT,
  PING,
  PONG
} MessageType;
typedef enum RejectReason { UNKNOWN_STREAM = 1, STREAM_BUSY } RejectReason;
typedef struct GeneratorConfig {
  unsigned index, seed, rate, kind, emergencyRate, tickMs;
} GeneratorConfig;
typedef struct Message {
  MessageType type;
  uint64_t nonce, epoch, session, request;
  union {
    char stream[NAME_SIZE];
    bool emergency;
    bool accepted;
    RejectReason reason;
    GeneratorConfig generator;
  } body;
} Message;

// Одна датаграмма CR1. Размер сообщения не включает завершающий NUL.
bool ProtocolEncode(const Message *m, char *data, size_t capacity,
                    size_t *size);
bool ProtocolDecode(Message *m, const char *data, size_t size);
NetResult ProtocolSend(int fd, const struct sockaddr_in *peer,
                       const Message *m);

#endif
