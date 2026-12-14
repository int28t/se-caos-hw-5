#include "protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #x); exit(1); } } while (0)

int main(void) {
  const char *valid[] = {"CR1 HELLO 37 North_1-Right",
                         "CR1 WELCOME 37 14 2 1 39 1000 0 200 20",
                         "CR1 ARRIVE 14 2 18446744073709551615 1",
                         "CR1 RESULT 14 2 9 0",
                         "CR1 REJECT 37 3",
                         "CR1 PING 14 2 5",
                         "CR1 PONG 14 2 5",
                         "CR1 WATCH 37 5",
                         "CR1 WATCH_KEEP 37 14",
                         "CR1 WATCH_BYE 37 14",
                         "CR1 KICK 37 5",
                         "CR1 UNSUB 5 37",
                         "CR1 STOP 37 0 5 3 2 71",
                         "CR1 STOP_ACK 37 3 5"};
  Message message;
  for (size_t i = 0; i < sizeof(valid) / sizeof(*valid); ++i) {
    size_t length = strlen(valid[i]), size;
    char text[NET_DATAGRAM_SIZE];
    memcpy(text, valid[i], length);
    CHECK(ProtocolDecode(&message, text, length));
    CHECK(ProtocolEncode(&message, text, sizeof(text), &size) &&
          size == length);
    CHECK(strcmp(text, valid[i]) == 0 &&
          !ProtocolEncode(&message, text, size, &size));
  }
  const char *bad[] = {"CR2 HELLO 1 A",
                       "CR1 HELLO 1 A extra",
                       "CR1  HELLO 1 A",
                       "CR1 HELLO 0 A",
                       "CR1 OTHER 1 A",
                       "CR1 HELLO 1 a/b",
                       "CR1 WELCOME 1 2 3 1 39 1001 0 200 20",
                       "CR1 ARRIVE 1 2 3 01",
                       "CR1 ARRIVE 1 2 18446744073709551616 0",
                       "CR1 STOP 37 0 5 3 9 71"};
  for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
    CHECK(!ProtocolDecode(&message, bad[i], strlen(bad[i])));
  const char nul[] = "CR1 HELLO 1 A\0CR1 HELLO 2 B";
  CHECK(!ProtocolDecode(&message, nul, sizeof(nul) - 1));

  const char *snap = "CR1 SNAP 1 2 0 1 0 49 50 FLOW 0 0";
  CHECK(ProtocolDecode(&message, snap, strlen(snap)) &&
        message.body.view.part == 49 && message.body.view.count == 50);
  const char *badView = "CR1 EVENT 1 2 1 0 0 a\nb";
  CHECK(!ProtocolDecode(&message, badView, strlen(badView)));
  return 0;
}
