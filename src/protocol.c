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

#define CR1_NAME(symbol, wire) [symbol] = wire,
static const char *const messageNames[] = {CR1_TYPES(CR1_NAME)};
#undef CR1_NAME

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

static bool LineText(const char *text, size_t size, size_t capacity) {
  if (!size || size >= capacity || text[0] == ' ')
    return false;
  for (size_t i = 0; i < size; ++i)
    if ((unsigned char)text[i] < ' ' || (unsigned char)text[i] == 127)
      return false;
  return true;
}

static bool Tail(MessageFields *f, char *text, size_t capacity) {
  const char *source = f->reading ? f->next : text;
  if (!source)
    return false;
  size_t length = strnlen(source, capacity);
  if (!LineText(source, length, capacity))
    return false;
  if (!f->reading)
    return AddField(f, text, length);
  memcpy(text, source, length + 1);
  f->next = NULL;
  return true;
}

static const char *const actions[] = {"list", "off", "on", "unwatch"};

static bool ControlFields(MessageFields *f, ControlCommand *command) {
  if (f->reading) {
    const char *action = Word(&f->next);
    if (!action || !ControlParse(command, action, f->next))
      return false;
    f->next = NULL;
    return true;
  }
  if ((unsigned)command->action >= sizeof(actions) / sizeof(*actions))
    return false;
  const char *action = actions[command->action];
  return AddField(f, action, strlen(action)) &&
         (command->action == CTL_LIST ||
          (command->action == CTL_UNWATCH ? Id(f, &command->nonce)
                                          : StreamField(f, command->stream)));
}

static bool ViewFields(MessageFields *f, Message *m) {
  ViewFrame *v = &m->body.view;
  if (!Id(f, &m->nonce) || !Id(f, &m->epoch) ||
      !Field(f, &v->sequence, m->type == MODEL_EVENT, UINT64_MAX))
    return false;
  if (m->type == WATERMARK)
    return true;
  if (m->type == SNAP_PART) {
    if (!Id(f, &m->request) || !Field(f, &v->now, 0, UINT64_MAX) ||
        !SmallField(f, &v->part, 0, VIEW_PARTS - 1) ||
        !SmallField(f, &v->count, v->part + 1, VIEW_PARTS))
      return false;
  } else {
    if (!f->reading && (v->stream < -1 || v->stream >= MAX_STREAMS))
      return false;
    unsigned stream = f->reading ? 0 : (unsigned)(v->stream + 1);
    if (!Field(f, &v->now, 0, UINT64_MAX) ||
        !SmallField(f, &stream, 0, MAX_STREAMS))
      return false;
    v->stream = (int)stream - 1;
  }
  return Tail(f, v->text, sizeof(v->text));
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
  case SNAP_PART:
  case MODEL_EVENT:
  case WATERMARK:
    return ViewFields(f, m);
  case ADMIN_REQUEST:
    return Id(f, &m->request) && ControlFields(f, &m->body.command);
  case ADMIN_REPLY: {
    uint64_t failed = f->reading ? 0 : m->body.control.failed;
    if (!Id(f, &m->request) || !Field(f, &failed, 0, 1) ||
        !Tail(f, m->body.control.text, sizeof(m->body.control.text)))
      return false;
    m->body.control.failed = failed != 0;
    return true;
  }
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

bool EventLine(char *line, size_t capacity, const ViewFrame *v) {
  int n = snprintf(line, capacity, "EVENT %" PRIu64 " %" PRIu64 " %d %s\n",
                   v->sequence, v->now, v->stream, v->text);
  return n > 0 && (size_t)n < capacity;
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
