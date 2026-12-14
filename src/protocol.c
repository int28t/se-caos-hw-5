#include "protocol.h"
#include "net.h"
#include <inttypes.h>
#include <stdio.h>
#include <string.h>

static bool Valid(const Message *m) {
  switch (m->type) {
  case HELLO:
    return m->nonce && memchr(m->body.stream, 0, sizeof(m->body.stream)) &&
           ValidName(m->body.stream);
  case WELCOME:
    return m->nonce && m->epoch && m->session;
  case ARRIVE:
  case RESULT:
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
    n = snprintf(data, capacity, "CR1 WELCOME %" PRIu64 " %" PRIu64 " %" PRIu64,
                 m->nonce, m->epoch, m->session);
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

bool ProtocolDecode(Message *m, const char *data, size_t size) {
  if (!size || size > NET_DATAGRAM_SIZE || memchr(data, 0, size))
    return false;
  char text[NET_DATAGRAM_SIZE + 1];
  memcpy(text, data, size);
  text[size] = 0;
  char *tokens[6], *word = text;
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
  } else if (count == 5 && !strcmp(tokens[1], "WELCOME")) {
    if (!Number(tokens[2], UINT64_MAX, &parsed.nonce) ||
        !Number(tokens[3], UINT64_MAX, &parsed.epoch) ||
        !Number(tokens[4], UINT64_MAX, &parsed.session))
      return false;
    parsed.type = WELCOME;
  } else if (count == 6 &&
             (!strcmp(tokens[1], "ARRIVE") || !strcmp(tokens[1], "RESULT"))) {
    uint64_t flag;
    if (!Number(tokens[2], UINT64_MAX, &parsed.epoch) ||
        !Number(tokens[3], UINT64_MAX, &parsed.session) ||
        !Number(tokens[4], UINT64_MAX, &parsed.request) ||
        strlen(tokens[5]) != 1 || !Number(tokens[5], 1, &flag))
      return false;
    if (!strcmp(tokens[1], "ARRIVE")) {
      parsed.type = ARRIVE;
      parsed.body.emergency = flag != 0;
    } else {
      parsed.type = RESULT;
      parsed.body.accepted = flag != 0;
    }
  } else {
    return false;
  }
  if (!Valid(&parsed))
    return false;
  *m = parsed;
  return true;
}
