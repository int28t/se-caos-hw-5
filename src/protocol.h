#ifndef PROTOCOL_H
#define PROTOCOL_H

#include "crossroad.h"

typedef enum MessageType { HELLO, WELCOME, ARRIVE, RESULT } MessageType;
typedef struct Message {
  MessageType type;
  uint64_t nonce, epoch, session, request;
  union {
    char stream[NAME_SIZE];
    bool emergency;
    bool accepted;
  } body;
} Message;

// Одна датаграмма CR1. Размер сообщения не включает завершающий NUL.
bool ProtocolEncode(const Message *m, char *data, size_t capacity,
                    size_t *size);
bool ProtocolDecode(Message *m, const char *data, size_t size);

#endif
