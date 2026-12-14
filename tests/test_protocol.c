#include "net.h"
#include "protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #x); exit(1); } } while (0)

static Message RoundTrip(Message input, const char *expected) {
  char text[NET_DATAGRAM_SIZE];
  size_t size;
  CHECK(ProtocolEncode(&input, text, sizeof(text), &size));
  CHECK(size == strlen(expected) && strcmp(text, expected) == 0);
  CHECK(!ProtocolEncode(&input, text, size, &size));
  memset(text, 'x', sizeof(text));
  memcpy(text, expected, size);
  Message output;
  CHECK(ProtocolDecode(&output, text, size));
  CHECK(output.type == input.type && output.nonce == input.nonce &&
        output.epoch == input.epoch && output.session == input.session &&
        output.request == input.request);
  return output;
}

int main(void) {
  Message hello = {.type = HELLO, .nonce = 37, .body.stream = "North_1-Right"};
  Message result = RoundTrip(hello, "CR1 HELLO 37 North_1-Right");
  CHECK(strcmp(result.body.stream, hello.body.stream) == 0);
  result = RoundTrip((Message){.type = WELCOME,
                               .nonce = 37,
                               .epoch = 14,
                               .session = 2,
                               .body.generator = {1, 39, 1000, CAR, 200, 20}},
                     "CR1 WELCOME 37 14 2 1 39 1000 0 200 20");
  CHECK(result.body.generator.index == 1 && result.body.generator.seed == 39 &&
        result.body.generator.rate == 1000 &&
        result.body.generator.kind == CAR &&
        result.body.generator.emergencyRate == 200 &&
        result.body.generator.tickMs == 20);
  result = RoundTrip(
      (Message){.type = REJECT, .nonce = 37, .body.reason = STREAM_BUSY},
      "CR1 REJECT 37 2");
  CHECK(result.body.reason == STREAM_BUSY);
  (void)RoundTrip(
      (Message){.type = PING, .epoch = 14, .session = 2, .request = 5},
      "CR1 PING 14 2 5");
  (void)RoundTrip(
      (Message){.type = PONG, .epoch = 14, .session = 2, .request = 5},
      "CR1 PONG 14 2 5");
  (void)RoundTrip((Message){.type = WATCH, .nonce = 37, .request = 5},
                  "CR1 WATCH 37 5");
  (void)RoundTrip((Message){.type = WATCH_KEEP, .nonce = 37, .epoch = 14},
                  "CR1 WATCH_KEEP 37 14");
  (void)RoundTrip((Message){.type = WATCH_BYE, .nonce = 37, .epoch = 14},
                  "CR1 WATCH_BYE 37 14");
  result = RoundTrip(
      (Message){.type = REJECT, .nonce = 37, .body.reason = WATCH_LIMIT},
      "CR1 REJECT 37 3");
  CHECK(result.body.reason == WATCH_LIMIT);
  result = RoundTrip((Message){.type = ARRIVE,
                               .epoch = 14,
                               .session = 2,
                               .request = UINT64_MAX,
                               .body.emergency = true},
                     "CR1 ARRIVE 14 2 18446744073709551615 1");
  CHECK(result.body.emergency);
  result = RoundTrip((Message){.type = RESULT,
                               .epoch = 14,
                               .session = 2,
                               .request = 9,
                               .body.accepted = false},
                     "CR1 RESULT 14 2 9 0");
  CHECK(!result.body.accepted);

  const char *bad[] = {"",
                       "CR2 HELLO 1 A",
                       "CR1 OTHER 1 A",
                       "CR1 HELLO 1",
                       "CR1 HELLO 1 A extra",
                       "CR1 HELLO 0 A",
                       "CR1 HELLO 1 a/b",
                       "CR1  HELLO 1 A",
                       " CR1 HELLO 1 A",
                       "CR1 HELLO 1 A ",
                       "CR1 HELLO 1 A\n",
                       "CR1 WELCOME 1 0 2 1 39 1000 0 200 20",
                       "CR1 WELCOME 1 2 0 1 39 1000 0 200 20",
                       "CR1 WELCOME 1 2 3 1 39 1001 0 200 20",
                       "CR1 WELCOME 1 2 3 1 39 1000 0 200 0",
                       "CR1 REJECT 1 5",
                       "CR1 WATCH_KEEP 1 0",
                       "CR1 WATCH_BYE 0 1",
                       "CR1 WATCH_BYE 1 1 extra",
                       "CR1 PING 1 2 0",
                       "CR1 ARRIVE 1 2 0 1",
                       "CR1 ARRIVE 1 2 3 2",
                       "CR1 ARRIVE 1 2 3 01",
                       "CR1 RESULT 1 +2 3 0",
                       "CR1 ARRIVE 1 2 18446744073709551616 0",
                       "CR1 RESULT 1 2 3 1 extra"};
  for (size_t i = 0; i < sizeof(bad) / sizeof(*bad); ++i)
    CHECK(!ProtocolDecode(&result, bad[i], strlen(bad[i])));
  const char nul[] = "CR1 HELLO 1 A\0CR1 HELLO 2 B";
  CHECK(!ProtocolDecode(&result, nul, sizeof(nul) - 1));
  char data[NET_DATAGRAM_SIZE + 1];
  memset(data, 'A', sizeof(data));
  CHECK(!ProtocolDecode(&result, data, sizeof(data)));
  memset(hello.body.stream, 'A', sizeof(hello.body.stream));
  size_t size;
  CHECK(!ProtocolEncode(&hello, data, sizeof(data), &size));

  ViewFrame view;
  const char *event = "CR1 EVENT 1 2 3 400 0 Начало фазы: имя=cars";
  CHECK(ViewDecode(&view, event, strlen(event)) && view.type == MODEL_EVENT &&
        view.sequence == 3 && view.stream == -1 && view.now == 400 &&
        strcmp(view.text, "Начало фазы: имя=cars") == 0);
  const char *part = "CR1 SNAP 1 2 0 1 0 49 50 FLOW 0 0";
  CHECK(ViewDecode(&view, part, strlen(part)) && view.type == SNAP_PART &&
        view.part == VIEW_PARTS - 1 && view.count == VIEW_PARTS);
  const char *mark = "CR1 MARK 1 2 0";
  CHECK(ViewDecode(&view, mark, strlen(mark)) && view.type == WATERMARK);
  const char *badView[] = {
      "CR1 SNAP 1 2 0 1 0 4 4 FLOW 0 0", "CR1 SNAP 1 2 0 0 0 0 3 STATE 0",
      "CR1 SNAP 1 2 0 1 0 0 51 STATE 0", "CR1 MARK 1 2 1 extra",
      "CR1 EVENT 1 2 0 0 0 noop",        "CR1 EVENT 1 2 1 0 17 noop",
      "CR1 EVENT 1 2 1 0 0 a\nb"};
  for (size_t i = 0; i < sizeof(badView) / sizeof(*badView); ++i)
    CHECK(!ViewDecode(&view, badView[i], strlen(badView[i])));

  (void)RoundTrip((Message){.type = KICK, .epoch = 37, .session = 5},
                  "CR1 KICK 37 5");
  (void)RoundTrip((Message){.type = UNSUB, .epoch = 37, .nonce = 5},
                  "CR1 UNSUB 5 37");
  result = RoundTrip((Message){.type = STOP_NOTICE,
                               .epoch = 37,
                               .nonce = 5,
                               .body.stop = {71, SIGNAL, SIGINT}},
                     "CR1 STOP 37 0 5 3 2 71");
  CHECK(result.body.stop.reason == SIGNAL && result.body.stop.signo == SIGINT &&
        result.body.stop.sequence == 71);
  (void)RoundTrip(
      (Message){.type = STOP_ACK, .epoch = 37, .session = 3, .nonce = 5},
      "CR1 STOP_ACK 37 3 5");
  const char *badStop[] = {"CR1 STOP 37 0 5 0 0 71", "CR1 STOP 37 0 5 3 9 71",
                           "CR1 STOP 37 0 5 1 2 71", "CR1 STOP_ACK 37 0 0"};
  for (size_t i = 0; i < sizeof(badStop) / sizeof(*badStop); ++i)
    CHECK(!ProtocolDecode(&result, badStop[i], strlen(badStop[i])));
  ControlCommand command;
  Datagram packet = {.data = "CR1 CTL 10 off North"};
  packet.size = strlen(packet.data);
  CHECK(ControlDecode(&command, &packet) && command.request == 10 &&
        command.action == CTL_OFF && strcmp(command.stream, "North") == 0);
  packet.data[packet.size++] = ' ';
  CHECK(!ControlDecode(&command, &packet));
  strcpy(packet.data, "CR1 CTL_RESULT 10 1 Ошибка");
  packet.size = strlen(packet.data);
  ControlReply answer;
  CHECK(ControlDecodeReply(&answer, &packet) && answer.request == 10 &&
        answer.failed && strcmp(answer.text, "Ошибка") == 0);
  return 0;
}
