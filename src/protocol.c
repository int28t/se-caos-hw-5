#include "protocol.h"
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <string.h>

static bool Valid(const Message *m) {
  const GeneratorConfig *g = &m->body.generator;
  switch (m->type) {
  case HELLO:
    return m->nonce && memchr(m->body.stream, 0, sizeof(m->body.stream)) &&
           ValidName(m->body.stream);
  case WELCOME:
    return m->nonce && m->epoch && m->session && g->index < MAX_STREAMS &&
           g->rate <= 1000 && g->kind <= PEDESTRIAN &&
           g->emergencyRate <= 1000 && g->tickMs && g->tickMs <= 60000;
  case REJECT:
    return m->nonce &&
           (m->body.reason == UNKNOWN_STREAM || m->body.reason == STREAM_BUSY ||
            m->body.reason == WATCH_LIMIT);
  case WATCH:
    return m->nonce && m->request;
  case WATCH_KEEP:
  case WATCH_BYE:
    return m->nonce && m->epoch;
  case ARRIVE:
  case RESULT:
  case PING:
  case PONG:
    return m->epoch && m->session && m->request;
  }
  return false;
}

bool ProtocolEncode(const Message *m, char *data, size_t capacity,
                    size_t *size) {
  if (!capacity || !Valid(m))
    return false;
  int n = -1;
  switch (m->type) {
  case HELLO:
    n = snprintf(data, capacity, "CR1 HELLO %" PRIu64 " %s", m->nonce,
                 m->body.stream);
    break;
  case WELCOME:
    n = snprintf(
        data, capacity,
        "CR1 WELCOME %" PRIu64 " %" PRIu64 " %" PRIu64 " %u %u %u %u %u %u",
        m->nonce, m->epoch, m->session, m->body.generator.index,
        m->body.generator.seed, m->body.generator.rate, m->body.generator.kind,
        m->body.generator.emergencyRate, m->body.generator.tickMs);
    break;
  case REJECT:
    n = snprintf(data, capacity, "CR1 REJECT %" PRIu64 " %u", m->nonce,
                 (unsigned)m->body.reason);
    break;
  case WATCH:
    n = snprintf(data, capacity, "CR1 WATCH %" PRIu64 " %" PRIu64, m->nonce,
                 m->request);
    break;
  case WATCH_KEEP:
  case WATCH_BYE:
    n = snprintf(data, capacity, "CR1 %s %" PRIu64 " %" PRIu64,
                 m->type == WATCH_KEEP ? "WATCH_KEEP" : "WATCH_BYE", m->nonce,
                 m->epoch);
    break;
  case PING:
  case PONG:
    n = snprintf(data, capacity, "CR1 %s %" PRIu64 " %" PRIu64 " %" PRIu64,
                 m->type == PING ? "PING" : "PONG", m->epoch, m->session,
                 m->request);
    break;
  case ARRIVE:
  case RESULT:
    n = snprintf(
        data, capacity, "CR1 %s %" PRIu64 " %" PRIu64 " %" PRIu64 " %u",
        m->type == ARRIVE ? "ARRIVE" : "RESULT", m->epoch, m->session,
        m->request,
        (unsigned)(m->type == ARRIVE ? m->body.emergency : m->body.accepted));
    break;
  }
  if (n <= 0 || (size_t)n >= capacity || (size_t)n > NET_DATAGRAM_SIZE)
    return false;
  *size = (size_t)n;
  return true;
}

static bool ReadWelcome(Message *m, char **tokens) {
  const uint64_t limits[] = {MAX_STREAMS - 1, UINT32_MAX, 1000,
                             PEDESTRIAN,      1000,       60000};
  uint64_t values[sizeof(limits) / sizeof(*limits)];
  if (!Number(tokens[2], UINT64_MAX, &m->nonce) ||
      !Number(tokens[3], UINT64_MAX, &m->epoch) ||
      !Number(tokens[4], UINT64_MAX, &m->session))
    return false;
  for (size_t i = 0; i < sizeof(limits) / sizeof(*limits); ++i)
    if (!Number(tokens[i + 5], limits[i], &values[i]))
      return false;
  m->type = WELCOME;
  m->body.generator = (GeneratorConfig){.index = (unsigned)values[0],
                                        .seed = (unsigned)values[1],
                                        .rate = (unsigned)values[2],
                                        .kind = (unsigned)values[3],
                                        .emergencyRate = (unsigned)values[4],
                                        .tickMs = (unsigned)values[5]};
  return true;
}

bool ProtocolDecode(Message *m, const char *data, size_t size) {
  if (!size || size > NET_DATAGRAM_SIZE || memchr(data, 0, size))
    return false;
  char text[NET_DATAGRAM_SIZE + 1];
  memcpy(text, data, size);
  text[size] = 0;
  char *tokens[11], *word = text;
  unsigned count = 0;
  for (;;) {
    if (!*word || count == sizeof(tokens) / sizeof(*tokens))
      return false;
    tokens[count++] = word;
    char *space = strchr(word, ' ');
    if (!space)
      break;
    *space = 0;
    if (!*word)
      return false;
    word = space + 1;
  }
  if (count < 4 || strcmp(tokens[0], "CR1"))
    return false;
  Message parsed = {0};
  if (count == 4 && !strcmp(tokens[1], "HELLO")) {
    if (!Number(tokens[2], UINT64_MAX, &parsed.nonce) || !ValidName(tokens[3]))
      return false;
    parsed.type = HELLO;
    strcpy(parsed.body.stream, tokens[3]);
  } else if (count == 11 && !strcmp(tokens[1], "WELCOME")) {
    if (!ReadWelcome(&parsed, tokens))
      return false;
  } else if (count == 4 && !strcmp(tokens[1], "REJECT")) {
    uint64_t reason;
    if (!Number(tokens[2], UINT64_MAX, &parsed.nonce) ||
        !Number(tokens[3], WATCH_LIMIT, &reason))
      return false;
    parsed.type = REJECT;
    parsed.body.reason = (RejectReason)reason;
  } else if (count == 4 && !strcmp(tokens[1], "WATCH")) {
    if (!Number(tokens[2], UINT64_MAX, &parsed.nonce) ||
        !Number(tokens[3], UINT64_MAX, &parsed.request))
      return false;
    parsed.type = WATCH;
  } else if (count == 4 && (!strcmp(tokens[1], "WATCH_KEEP") ||
                            !strcmp(tokens[1], "WATCH_BYE"))) {
    if (!Number(tokens[2], UINT64_MAX, &parsed.nonce) ||
        !Number(tokens[3], UINT64_MAX, &parsed.epoch))
      return false;
    parsed.type = !strcmp(tokens[1], "WATCH_KEEP") ? WATCH_KEEP : WATCH_BYE;
  } else {
    if (count == 5 && !strcmp(tokens[1], "PING"))
      parsed.type = PING;
    else if (count == 5 && !strcmp(tokens[1], "PONG"))
      parsed.type = PONG;
    else if (count == 6 && !strcmp(tokens[1], "ARRIVE"))
      parsed.type = ARRIVE;
    else if (count == 6 && !strcmp(tokens[1], "RESULT"))
      parsed.type = RESULT;
    else
      return false;
    if (!Number(tokens[2], UINT64_MAX, &parsed.epoch) ||
        !Number(tokens[3], UINT64_MAX, &parsed.session) ||
        !Number(tokens[4], UINT64_MAX, &parsed.request))
      return false;
    if (count == 6) {
      uint64_t flag;
      if (strlen(tokens[5]) != 1 || !Number(tokens[5], 1, &flag))
        return false;
      if (parsed.type == ARRIVE)
        parsed.body.emergency = flag != 0;
      else
        parsed.body.accepted = flag != 0;
    }
  }
  if (!Valid(&parsed))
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

static bool ViewText(const char *text, size_t size) {
  if (!size || size >= VIEW_TEXT_SIZE || text[0] == ' ')
    return false;
  for (size_t i = 0; i < size; ++i)
    if ((unsigned char)text[i] < ' ' || (unsigned char)text[i] == 127)
      return false;
  return true;
}

static bool ViewValid(const ViewFrame *v) {
  if (!v->nonce || !v->epoch)
    return false;
  if (v->type == WATERMARK)
    return true;
  const char *end = memchr(v->text, 0, sizeof(v->text));
  if (!end || !ViewText(v->text, (size_t)(end - v->text)))
    return false;
  switch (v->type) {
  case SNAP_PART:
    return v->request && v->part < v->count && v->count <= VIEW_PARTS;
  case MODEL_EVENT:
    return v->sequence && v->stream >= -1 && v->stream < MAX_STREAMS;
  case WATERMARK:
    break;
  }
  return false;
}

NetResult ViewSend(int fd, const struct sockaddr_in *peer, const ViewFrame *v) {
  char text[NET_DATAGRAM_SIZE];
  int n = -1;
  if (ViewValid(v)) {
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
  if (n <= 0 || (size_t)n >= sizeof(text)) {
    errno = EINVAL;
    return NET_ERROR;
  }
  return NetSend(fd, peer, text, (size_t)n);
}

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

bool ViewDecode(ViewFrame *v, const char *data, size_t size) {
  if (!size || size > NET_DATAGRAM_SIZE || memchr(data, 0, size))
    return false;
  char text[NET_DATAGRAM_SIZE + 1], *rest = text;
  memcpy(text, data, size);
  text[size] = 0;
  if (strcmp(Word(&rest), "CR1") || !rest)
    return false;
  const char *kind = Word(&rest);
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
    if (!rest || !ViewText(rest, strlen(rest)))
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
