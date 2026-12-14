#ifndef PROTOCOL_H
#define PROTOCOL_H

#include "crossroad.h"
#include "net.h"

#define CR1_TYPES(X) \
  X(HELLO, "HELLO") \
  X(WELCOME, "WELCOME") \
  X(ARRIVE, "ARRIVE") \
  X(RESULT, "RESULT") \
  X(REJECT, "REJECT") \
  X(PING, "PING") \
  X(PONG, "PONG") \
  X(WATCH, "WATCH") \
  X(WATCH_KEEP, "WATCH_KEEP") \
  X(WATCH_BYE, "WATCH_BYE") \
  X(KICK, "KICK") \
  X(UNSUB, "UNSUB") \
  X(STOP_NOTICE, "STOP") \
  X(STOP_ACK, "STOP_ACK") \
  X(SNAP_PART, "SNAP") \
  X(MODEL_EVENT, "EVENT") \
  X(WATERMARK, "MARK") \
  X(ADMIN_REQUEST, "CTL") \
  X(ADMIN_REPLY, "CTL_RESULT")

#define CR1_ENUM(symbol, wire) symbol,
typedef enum MessageType { CR1_TYPES(CR1_ENUM) } MessageType;
#undef CR1_ENUM
typedef enum RejectReason {
  UNKNOWN_STREAM = 1,
  STREAM_BUSY,
  WATCH_LIMIT,
  STREAM_DISABLED
} RejectReason;
typedef struct GeneratorConfig {
  unsigned index, seed, rate, kind, emergencyRate, tickMs;
} GeneratorConfig;
typedef struct StopNotice {
  uint64_t sequence;
  Stop reason;
  unsigned signo;
} StopNotice;
#define CONTROL_TEXT_SIZE 920
#define VIEW_PARTS (2 + 2 * MAX_STREAMS + MAX_PHASES)
#define VIEW_TEXT_SIZE 800

typedef enum ControlAction {
  CTL_LIST,
  CTL_OFF,
  CTL_ON,
  CTL_UNWATCH
} ControlAction;
typedef struct ControlCommand {
  uint64_t nonce;
  ControlAction action;
  char stream[NAME_SIZE];
} ControlCommand;
typedef struct ControlReply {
  bool failed;
  char text[CONTROL_TEXT_SIZE];
} ControlReply;
typedef struct ViewFrame {
  uint64_t sequence, now;
  unsigned part, count;
  int stream;
  char text[VIEW_TEXT_SIZE];
} ViewFrame;
typedef struct Message {
  MessageType type;
  uint64_t nonce, epoch, session, request;
  union {
    char stream[NAME_SIZE];
    bool emergency, accepted;
    RejectReason reason;
    GeneratorConfig generator;
    StopNotice stop;
    ViewFrame view;
    ControlCommand command;
    ControlReply control;
  } body;
} Message;

// Одна датаграмма CR1. Размер сообщения не включает завершающий NUL.
bool ProtocolEncode(const Message *m, char *data, size_t capacity,
                    size_t *size);
bool ProtocolDecode(Message *m, const char *data, size_t size);
NetResult ProtocolSend(int fd, const struct sockaddr_in *peer,
                       const Message *m);
bool EventLine(char *line, size_t capacity, const ViewFrame *v);
bool ControlParse(ControlCommand *command, const char *action, const char *arg);

#endif
