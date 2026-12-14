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
  PONG,
  WATCH,
  WATCH_KEEP,
  WATCH_BYE
} MessageType;
typedef enum RejectReason {
  UNKNOWN_STREAM = 1,
  STREAM_BUSY,
  WATCH_LIMIT
} RejectReason;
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

#define VIEW_PARTS (2 + 2 * MAX_STREAMS + MAX_PHASES)
#define VIEW_TEXT_SIZE 800

typedef enum ViewType { SNAP_PART, MODEL_EVENT, WATERMARK } ViewType;
typedef struct ViewFrame {
  ViewType type;
  uint64_t nonce, epoch, sequence, now, request;
  unsigned part, count;
  int stream;
  char text[VIEW_TEXT_SIZE];
} ViewFrame;

// Одна датаграмма CR1. Размер сообщения не включает завершающий NUL.
bool ProtocolEncode(const Message *m, char *data, size_t capacity,
                    size_t *size);
bool ProtocolDecode(Message *m, const char *data, size_t size);
NetResult ProtocolSend(int fd, const struct sockaddr_in *peer,
                       const Message *m);
NetResult ViewSend(int fd, const struct sockaddr_in *peer, const ViewFrame *v);
bool ViewDecode(ViewFrame *v, const char *data, size_t size);
bool EventLine(char *line, size_t capacity, const ViewFrame *v);

#endif
