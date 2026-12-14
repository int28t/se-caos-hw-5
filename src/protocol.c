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
           (m->body.reason == UNKNOWN_STREAM || m->body.reason == STREAM_BUSY);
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
        !Number(tokens[3], STREAM_BUSY, &reason))
      return false;
    parsed.type = REJECT;
    parsed.body.reason = (RejectReason)reason;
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
