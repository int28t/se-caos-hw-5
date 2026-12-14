#include "protocol.h"
#include "shutdown.h"
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#define EVENT_WINDOW 64
#define RETRY (120 * NS)
#define GAP_DELAY (40 * NS)
#define TIMEOUT (3000 * NS)
#define KEEP_INTERVAL (250 * NS)

typedef struct Assembly {
  char lines[VIEW_PARTS][VIEW_TEXT_SIZE];
  uint64_t parts, sequence, now;
  unsigned count;
} Assembly;

typedef struct Observer {
  Assembly snap;
  ViewFrame events[EVENT_WINDOW];
  uint64_t nonce, epoch, request, sequence, highest;
  uint64_t last, retryAt, snapshotSince, gapAt, keepAt;
  bool ready, stopping;
} Observer;

static bool PrintSnapshot(const Assembly *s) {
  char line[VIEW_TEXT_SIZE + 1];
  int n = snprintf(line, sizeof(line), "SNAP_BEGIN %" PRIu64 " %" PRIu64 "\n",
                   s->sequence, s->now);
  if (n <= 0 || (size_t)n >= sizeof(line) || !WriteText(STDOUT_FILENO, line))
    return false;
  for (unsigned i = 0; i < s->count; ++i) {
    n = snprintf(line, sizeof(line), "%s\n", s->lines[i]);
    if (n <= 0 || (size_t)n >= sizeof(line) || !WriteText(STDOUT_FILENO, line))
      return false;
  }
  n = snprintf(line, sizeof(line), "SNAP_END %" PRIu64 "\n", s->sequence);
  return n > 0 && (size_t)n < sizeof(line) && WriteText(STDOUT_FILENO, line);
}

static bool SnapshotPart(Observer *o, const ViewFrame *v) {
  if (o->ready || v->request != o->request || v->sequence < o->sequence)
    return true;
  Assembly *s = &o->snap;
  if (!s->count) {
    s->count = v->count;
    s->sequence = v->sequence;
    s->now = v->now;
  }
  if (s->count != v->count || s->sequence != v->sequence || s->now != v->now)
    return true;
  uint64_t bit = UINT64_C(1) << v->part;
  if (!(s->parts & bit)) {
    strcpy(s->lines[v->part], v->text);
    s->parts |= bit;
  }
  if (s->parts == (UINT64_C(1) << s->count) - 1) {
    if (!PrintSnapshot(s))
      return false;
    o->sequence = s->sequence;
    o->ready = true;
  }
  return true;
}

static bool Flush(Observer *o, uint64_t now) {
  if (!o->ready)
    return true;
  while (o->sequence < o->highest) {
    uint64_t expected = o->sequence + 1;
    ViewFrame *event = &o->events[expected % EVENT_WINDOW];
    if (event->sequence != expected) {
      if (!o->gapAt)
        o->gapAt = now + GAP_DELAY;
      return true;
    }
    char line[NET_DATAGRAM_SIZE];
    if (!EventLine(line, sizeof(line), event) ||
        !WriteText(STDOUT_FILENO, line))
      return false;
    o->sequence = expected;
    event->sequence = 0;
  }
  o->gapAt = 0;
  return true;
}

static bool Receive(void *context, const Datagram *packet, uint64_t now) {
  Observer *o = context;
  ViewFrame v;
  if (!ViewDecode(&v, packet->data, packet->size) || v.nonce != o->nonce ||
      (o->epoch && o->epoch != v.epoch))
    return true;
  o->epoch = v.epoch;
  o->last = now;
  if (v.sequence > o->highest)
    o->highest = v.sequence;
  if (v.type == MODEL_EVENT && v.sequence > o->sequence) {
    // При переполнении кольца сохраняем новое событие и восстанавливаем
    // пропущенный участок по снимку.
    ViewFrame *slot = &o->events[v.sequence % EVENT_WINDOW];
    if (slot->sequence < v.sequence)
      *slot = v;
  }
  return (v.type != SNAP_PART || SnapshotPart(o, &v)) && Flush(o, now);
}

static bool Resync(Observer *o, uint64_t now) {
  if (o->request == UINT64_MAX) {
    errno = EOVERFLOW;
    return false;
  }
  char line[128];
  int n = snprintf(line, sizeof(line),
                   "Синхронизация: пропуск после события=%" PRIu64 "\n",
                   o->sequence);
  if (n <= 0 || (size_t)n >= sizeof(line) || !WriteText(STDOUT_FILENO, line))
    return false;
  ++o->request;
  o->snap.count = 0;
  o->snap.parts = 0;
  o->ready = false;
  o->gapAt = 0;
  o->retryAt = o->snapshotSince = now;
  return true;
}

static NetResult SubscriptionMessage(const Observer *o, int fd,
                                     const struct sockaddr_in *address,
                                     MessageType type) {
  Message message = {.type = type,
                     .nonce = o->nonce,
                     .epoch = o->epoch,
                     .request = o->request};
  return ProtocolSend(fd, address, &message);
}

static int Run(Observer *o, int fd, const struct sockaddr_in *address) {
  struct pollfd ready = {.fd = fd, .events = POLLIN};
  while (!interrupted) {
    uint64_t now;
    if (!NetNow(&now))
      break;
    uint64_t deadline = o->last + TIMEOUT;
    if (!o->ready && o->snapshotSince + TIMEOUT < deadline)
      deadline = o->snapshotSince + TIMEOUT;
    if (now >= deadline) {
      fprintf(stderr, "Наблюдатель: таймаут %s\n",
              o->ready ? "связи" : "снимка");
      return 1;
    }
    if (o->gapAt && now >= o->gapAt && !Resync(o, now))
      break;
    if (!o->ready && now >= o->retryAt) {
      if (SubscriptionMessage(o, fd, address, WATCH) == NET_ERROR)
        break;
      o->retryAt = now + RETRY;
    }
    if (o->epoch && now >= o->keepAt) {
      if (SubscriptionMessage(o, fd, address, WATCH_KEEP) == NET_ERROR)
        break;
      o->keepAt = now + KEEP_INTERVAL;
    }
    uint64_t next = o->ready ? o->gapAt : o->retryAt;
    if (o->epoch && (!next || o->keepAt < next))
      next = o->keepAt;
    int result = NetWait(&ready, 1, next && next < deadline ? next : deadline);
    if (result < 0 && errno != EINTR)
      break;
    if (result <= 0)
      continue;
    if (ready.revents & (POLLERR | POLLHUP | POLLNVAL)) {
      errno = EIO;
      break;
    }
    Datagram packet;
    NetResult received = NetReceive(fd, &packet);
    if (received == NET_ERROR)
      break;
    if (received == NET_OK && NetSameAddress(&packet.peer, address)) {
      Message reply;
      if (ProtocolDecode(&reply, packet.data, packet.size) &&
          reply.nonce == o->nonce) {
        if (reply.type == STOP_NOTICE && !reply.session &&
            (!o->epoch || o->epoch == reply.epoch)) {
          o->epoch = reply.epoch;
          o->stopping = true;
          if (!ConfirmStop(fd, address, &reply, Receive, o))
            return 1;
          if (o->sequence < reply.body.stop.sequence)
            fprintf(stderr,
                    "Неполный журнал: последнее событие=%" PRIu64
                    ", на сервере=%" PRIu64 "\n",
                    o->sequence, reply.body.stop.sequence);
          if (!PrintStop(&reply.body.stop))
            return 1;
          return StopStatus(reply.body.stop.reason, reply.body.stop.signo);
        }
        if (reply.type == UNSUB && o->epoch == reply.epoch)
          return WriteText(STDOUT_FILENO, "Наблюдатель отключён сервером\n")
                     ? 0
                     : 1;
        if (!o->epoch && reply.type == REJECT &&
            reply.body.reason == WATCH_LIMIT) {
          fprintf(stderr, "Лимит наблюдателей исчерпан\n");
          return 2;
        }
      }
      if (!NetNow(&now) || !Receive(o, &packet, now))
        break;
    }
  }
  if (interrupted)
    return 128 + (int)interrupted;
  perror("Работа UDP-наблюдателя");
  return 1;
}

int main(int argc, char **argv) {
  struct sockaddr_in address;
  if (argc != 3 || !NetAddress(&address, argv[1], argv[2])) {
    fprintf(stderr, "Использование: crossroad_observer SERVER_IP PORT\n");
    return 2;
  }
  Observer observer = {.request = 1};
  if (!NetSignals() || !NetNow(&observer.last)) {
    perror("Инициализация наблюдателя");
    return 1;
  }
  observer.snapshotSince = observer.last;
  observer.nonce = (observer.last ^ ((uint64_t)getpid() << 32)) | 1;
  int fd = NetOpen(NULL);
  if (fd < 0) {
    perror("Открытие UDP-сокета");
    return 1;
  }
  int flags = fcntl(STDOUT_FILENO, F_GETFL);
  if (flags < 0 || fcntl(STDOUT_FILENO, F_SETFL, flags | O_NONBLOCK) < 0) {
    perror("stdout");
    (void)close(fd);
    return 1;
  }
  int status = Run(&observer, fd, &address);
  if (observer.epoch && !observer.stopping)
    (void)SubscriptionMessage(&observer, fd, &address, WATCH_BYE);
  if (close(fd) < 0 && !status)
    status = 1;
  if (fcntl(STDOUT_FILENO, F_SETFL, flags) < 0 && !status)
    status = 1;
  return status;
}
