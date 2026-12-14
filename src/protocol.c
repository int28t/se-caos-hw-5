#include "protocol.h"
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <string.h>

static char *Word(char **rest) {
  char *start = *rest;
  if (!start)
    return NULL;
  char *space = strchr(start, ' ');
  if (space)
    *space++ = 0;
  *rest = space;
  return start;
}

static bool ReadNumber(char **rest, uint64_t limit, uint64_t *value) {
  const char *word = Word(rest);
  return word && Number(word, limit, value);
}

static const char *FrameHeader(const char *data, size_t size, char *text,
                               char **rest) {
  if (!size || size > NET_DATAGRAM_SIZE || memchr(data, 0, size))
    return NULL;
  memcpy(text, data, size);
  text[size] = 0;
  *rest = text;
  return strcmp(Word(rest), "CR1") ? NULL : Word(rest);
}

static const char *const messageNames[] = {
    [HELLO] = "HELLO",
    [WELCOME] = "WELCOME",
    [ARRIVE] = "ARRIVE",
    [RESULT] = "RESULT",
    [REJECT] = "REJECT",
    [PING] = "PING",
    [PONG] = "PONG",
    [WATCH] = "WATCH",
    [WATCH_KEEP] = "WATCH_KEEP",
    [WATCH_BYE] = "WATCH_BYE",
    [KICK] = "KICK",
    [UNSUB] = "UNSUB",
    [STOP_NOTICE] = "STOP",
    [STOP_ACK] = "STOP_ACK",
};

typedef struct MessageFields {
  char *next;
  size_t available;
  bool reading;
} MessageFields;

static bool AddField(MessageFields *f, const char *text, size_t length) {
  if (length + 1 >= f->available)
    return false;
  *f->next++ = ' ';
  memcpy(f->next, text, length);
  f->next += length;
  *f->next = 0;
  f->available -= length + 1;
  return true;
}

static bool Field(MessageFields *f, uint64_t *value, uint64_t min,
                  uint64_t max) {
  if (f->reading)
    return ReadNumber(&f->next, max, value) && *value >= min;
  if (*value < min || *value > max)
    return false;
  char text[20], *end = text + sizeof(text), *digit = end;
  uint64_t n = *value;
  do {
    *--digit = (char)('0' + n % 10);
    n /= 10;
  } while (n);
  return AddField(f, digit, (size_t)(end - digit));
}

static bool Id(MessageFields *f, uint64_t *value) {
  return Field(f, value, 1, UINT64_MAX);
}

static bool SmallField(MessageFields *f, unsigned *value, unsigned min,
                       unsigned max) {
  uint64_t number = f->reading ? 0 : *value;
  if (!Field(f, &number, min, max))
    return false;
  *value = (unsigned)number;
  return true;
}

static bool Flag(MessageFields *f, bool *value) {
  const char *word = f->next;
  uint64_t flag = f->reading ? 0 : *value;
  if (!Field(f, &flag, 0, 1) || (f->reading && word[1]))
    return false;
  *value = flag != 0;
  return true;
}

static bool StreamField(MessageFields *f, char name[NAME_SIZE]) {
  if (!f->reading)
    return memchr(name, 0, NAME_SIZE) && ValidName(name) &&
           AddField(f, name, strlen(name));
  if (!f->next || !ValidName(f->next))
    return false;
  strcpy(name, f->next);
  f->next = NULL;
  return true;
}

static bool Transfer(MessageFields *f, Message *m) {
  GeneratorConfig *g = &m->body.generator;
  switch (m->type) {
  case HELLO:
    return Id(f, &m->nonce) && StreamField(f, m->body.stream);
  case WELCOME:
    return Id(f, &m->nonce) && Id(f, &m->epoch) && Id(f, &m->session) &&
           SmallField(f, &g->index, 0, MAX_STREAMS - 1) &&
           SmallField(f, &g->seed, 0, UINT32_MAX) &&
           SmallField(f, &g->rate, 0, 1000) &&
           SmallField(f, &g->kind, 0, PEDESTRIAN) &&
           SmallField(f, &g->emergencyRate, 0, 1000) &&
           SmallField(f, &g->tickMs, 1, 60000);
  case REJECT: {
    uint64_t reason = f->reading ? 0 : (uint64_t)m->body.reason;
    if (!Id(f, &m->nonce) ||
        !Field(f, &reason, UNKNOWN_STREAM, STREAM_DISABLED))
      return false;
    m->body.reason = (RejectReason)reason;
    return true;
  }
  case WATCH:
    return Id(f, &m->nonce) && Id(f, &m->request);
  case WATCH_KEEP:
  case WATCH_BYE:
  case UNSUB:
    return Id(f, &m->nonce) && Id(f, &m->epoch);
  case KICK:
    return Id(f, &m->epoch) && Id(f, &m->session);
  case STOP_ACK:
  case STOP_NOTICE: {
    if (!Id(f, &m->epoch) || !Field(f, &m->session, 0, UINT64_MAX) ||
        !Id(f, &m->nonce))
      return false;
    if (m->type == STOP_ACK)
      return true;
    StopNotice *stop = &m->body.stop;
    uint64_t reason = f->reading ? 0 : (uint64_t)stop->reason;
    if (!Field(f, &reason, PERIOD, UNREACHABLE) ||
        !SmallField(f, &stop->signo, 0, UINT8_MAX) ||
        !Field(f, &stop->sequence, 0, UINT64_MAX))
      return false;
    stop->reason = (Stop)reason;
    return reason == SIGNAL ? stop->signo == SIGINT || stop->signo == SIGTERM
                            : !stop->signo;
  }
  case ARRIVE:
  case RESULT:
  case PING:
  case PONG:
    return Id(f, &m->epoch) && Id(f, &m->session) && Id(f, &m->request) &&
           (m->type == ARRIVE   ? Flag(f, &m->body.emergency)
            : m->type == RESULT ? Flag(f, &m->body.accepted)
                                : true);
  }
  return false;
}

bool ProtocolEncode(const Message *m, char *data, size_t capacity,
                    size_t *size) {
  unsigned type = (unsigned)m->type;
  if (!capacity || type >= sizeof(messageNames) / sizeof(*messageNames))
    return false;
  int n = snprintf(data, capacity, "CR1 %s", messageNames[type]);
  if (n <= 0 || (size_t)n >= capacity)
    return false;
  MessageFields fields = {.next = data + n, .available = capacity - (size_t)n};
  Message copy = *m;
  if (!Transfer(&fields, &copy) ||
      (size_t)(fields.next - data) > NET_DATAGRAM_SIZE)
    return false;
  *size = (size_t)(fields.next - data);
  return true;
}

bool ProtocolDecode(Message *m, const char *data, size_t size) {
  char text[NET_DATAGRAM_SIZE + 1], *rest;
  const char *kind = FrameHeader(data, size, text, &rest);
  if (!kind)
    return false;
  unsigned type = 0;
  while (type < sizeof(messageNames) / sizeof(*messageNames) &&
         strcmp(kind, messageNames[type]))
    ++type;
  if (type == sizeof(messageNames) / sizeof(*messageNames))
    return false;
  Message parsed = {.type = (MessageType)type};
  MessageFields fields = {.next = rest, .reading = true};
  if (!Transfer(&fields, &parsed) || fields.next)
    return false;
  *m = parsed;
  return true;
}

NetResult ProtocolSend(int fd, const struct sockaddr_in *peer,
                       const Message *m) {
  char data[NET_DATAGRAM_SIZE];
  size_t size;
  if (!ProtocolEncode(m, data, sizeof(data), &size)) {
    errno = EINVAL;
    return NET_ERROR;
  }
  return NetSend(fd, peer, data, size);
}

static bool LineText(const char *text, size_t size, size_t capacity) {
  if (!size || size >= capacity || text[0] == ' ')
    return false;
  for (size_t i = 0; i < size; ++i)
    if ((unsigned char)text[i] < ' ' || (unsigned char)text[i] == 127)
      return false;
  return true;
}

static bool CheckedText(const char *text, size_t capacity) {
  const char *end = memchr(text, 0, capacity);
  return end && LineText(text, (size_t)(end - text), capacity);
}

static NetResult SendLine(int fd, const struct sockaddr_in *peer,
                          const char *text, int length) {
  if (length > 0 && length < NET_DATAGRAM_SIZE)
    return NetSend(fd, peer, text, (size_t)length);
  errno = EINVAL;
  return NET_ERROR;
}

static bool ViewValid(const ViewFrame *v) {
  if (!v->nonce || !v->epoch)
    return false;
  switch (v->type) {
  case SNAP_PART:
    return v->request && v->part < v->count && v->count <= VIEW_PARTS;
  case MODEL_EVENT:
    return v->sequence && v->stream >= -1 && v->stream < MAX_STREAMS;
  case WATERMARK:
    return true;
  }
  return false;
}

NetResult ViewSend(int fd, const struct sockaddr_in *peer, const ViewFrame *v) {
  char text[NET_DATAGRAM_SIZE];
  int n = -1;
  if (ViewValid(v) &&
      (v->type == WATERMARK || CheckedText(v->text, sizeof(v->text)))) {
    switch (v->type) {
    case SNAP_PART:
      n = snprintf(text, sizeof(text),
                   "CR1 SNAP %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64
                   " %" PRIu64 " %u %u %s",
                   v->nonce, v->epoch, v->sequence, v->request, v->now, v->part,
                   v->count, v->text);
      break;
    case MODEL_EVENT:
      n = snprintf(text, sizeof(text),
                   "CR1 EVENT %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64
                   " %u %s",
                   v->nonce, v->epoch, v->sequence, v->now,
                   (unsigned)(v->stream + 1), v->text);
      break;
    case WATERMARK:
      n = snprintf(text, sizeof(text),
                   "CR1 MARK %" PRIu64 " %" PRIu64 " %" PRIu64, v->nonce,
                   v->epoch, v->sequence);
      break;
    }
  }
  return SendLine(fd, peer, text, n);
}

bool ViewDecode(ViewFrame *v, const char *data, size_t size) {
  char text[NET_DATAGRAM_SIZE + 1], *rest;
  const char *kind = FrameHeader(data, size, text, &rest);
  if (!kind)
    return false;
  ViewFrame parsed = {0};
  if (!ReadNumber(&rest, UINT64_MAX, &parsed.nonce) ||
      !ReadNumber(&rest, UINT64_MAX, &parsed.epoch) ||
      !ReadNumber(&rest, UINT64_MAX, &parsed.sequence))
    return false;
  uint64_t part, count;
  if (!strcmp(kind, "SNAP")) {
    parsed.type = SNAP_PART;
    if (!ReadNumber(&rest, UINT64_MAX, &parsed.request) ||
        !ReadNumber(&rest, UINT64_MAX, &parsed.now) ||
        !ReadNumber(&rest, VIEW_PARTS - 1, &part) ||
        !ReadNumber(&rest, VIEW_PARTS, &count))
      return false;
    parsed.part = (unsigned)part;
    parsed.count = (unsigned)count;
  } else if (!strcmp(kind, "EVENT")) {
    parsed.type = MODEL_EVENT;
    if (!ReadNumber(&rest, UINT64_MAX, &parsed.now) ||
        !ReadNumber(&rest, MAX_STREAMS, &part))
      return false;
    parsed.stream = (int)part - 1;
  } else if (!strcmp(kind, "MARK") && !rest) {
    parsed.type = WATERMARK;
  } else {
    return false;
  }
  if (parsed.type != WATERMARK) {
    if (!rest || !LineText(rest, strlen(rest), sizeof(parsed.text)))
      return false;
    strcpy(parsed.text, rest);
  }
  if (!ViewValid(&parsed))
    return false;
  *v = parsed;
  return true;
}

bool EventLine(char *line, size_t capacity, const ViewFrame *v) {
  int n = snprintf(line, capacity, "EVENT %" PRIu64 " %" PRIu64 " %d %s\n",
                   v->sequence, v->now, v->stream, v->text);
  return n > 0 && (size_t)n < capacity;
}

NetResult ControlSend(int fd, const struct sockaddr_in *peer,
                      const ControlCommand *command) {
  char text[NET_DATAGRAM_SIZE];
  int n = -1;
  if (command->request) {
    switch (command->action) {
    case CTL_LIST:
      n = snprintf(text, sizeof(text), "CR1 CTL %" PRIu64 " list",
                   command->request);
      break;
    case CTL_OFF:
    case CTL_ON:
      if (memchr(command->stream, 0, sizeof(command->stream)) &&
          ValidName(command->stream))
        n = snprintf(
            text, sizeof(text), "CR1 CTL %" PRIu64 " %s %s", command->request,
            command->action == CTL_OFF ? "off" : "on", command->stream);
      break;
    case CTL_UNWATCH:
      if (command->nonce)
        n = snprintf(text, sizeof(text), "CR1 CTL %" PRIu64 " unwatch %" PRIu64,
                     command->request, command->nonce);
      break;
    }
  }
  return SendLine(fd, peer, text, n);
}

NetResult ControlRespond(int fd, const struct sockaddr_in *peer,
                         const ControlReply *reply) {
  char text[NET_DATAGRAM_SIZE];
  int n = -1;
  if (reply->request && CheckedText(reply->text, sizeof(reply->text)))
    n = snprintf(text, sizeof(text), "CR1 CTL_RESULT %" PRIu64 " %u %s",
                 reply->request, (unsigned)reply->failed, reply->text);
  return SendLine(fd, peer, text, n);
}

static char *ControlHeader(const Datagram *packet, const char *type, char *text,
                           uint64_t *request) {
  char *rest;
  const char *kind = FrameHeader(packet->data, packet->size, text, &rest);
  if (!kind || strcmp(kind, type) || !ReadNumber(&rest, UINT64_MAX, request) ||
      !*request)
    return NULL;
  return rest;
}

bool ControlParse(ControlCommand *command, const char *action,
                  const char *arg) {
  if (!strcmp(action, "list") && !arg) {
    command->action = CTL_LIST;
  } else if ((!strcmp(action, "off") || !strcmp(action, "on")) && arg &&
             ValidName(arg)) {
    command->action = !strcmp(action, "off") ? CTL_OFF : CTL_ON;
    strcpy(command->stream, arg);
  } else if (!strcmp(action, "unwatch") && arg &&
             Number(arg, UINT64_MAX, &command->nonce) && command->nonce) {
    command->action = CTL_UNWATCH;
  } else {
    return false;
  }
  return true;
}

bool ControlDecode(ControlCommand *command, const Datagram *packet) {
  char text[NET_DATAGRAM_SIZE + 1];
  ControlCommand parsed = {0};
  char *rest = ControlHeader(packet, "CTL", text, &parsed.request);
  const char *action = Word(&rest);
  if (!action || !ControlParse(&parsed, action, rest))
    return false;
  *command = parsed;
  return true;
}

bool ControlDecodeReply(ControlReply *reply, const Datagram *packet) {
  char text[NET_DATAGRAM_SIZE + 1];
  ControlReply parsed = {0};
  char *rest = ControlHeader(packet, "CTL_RESULT", text, &parsed.request);
  uint64_t failed;
  if (!ReadNumber(&rest, 1, &failed) || !rest ||
      !LineText(rest, strlen(rest), sizeof(parsed.text)))
    return false;
  parsed.failed = failed != 0;
  strcpy(parsed.text, rest);
  *reply = parsed;
  return true;
}
