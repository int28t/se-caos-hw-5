#include "protocol.h"
#include "shutdown.h"
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define STARTUP_TIMEOUT (10000 * NS)
#define MAX_OBSERVERS 8
#define WATCH_HEARTBEAT (250 * NS)
#define WATCH_LEASE (1500 * NS)
#define SNAP_INTERVAL (50 * NS)
#define CONTROL_HISTORY 16

typedef struct Worker {
  struct sockaddr_in address;
  uint64_t nonce, session, retired;
  Message reply;
  bool emergency, disabled;
} Worker;

typedef struct Subscriber {
  struct sockaddr_in address;
  Snapshot snapshot;
  uint64_t nonce, request, markAt, snapshotAt, expires;
} Subscriber;

typedef struct AdminRecord {
  struct sockaddr_in address;
  ControlReply reply;
} AdminRecord;

typedef struct Server {
  Model model;
  Worker workers[MAX_STREAMS];
  Subscriber subscribers[MAX_OBSERVERS];
  AdminRecord commands[CONTROL_HISTORY];
  uint64_t retiredWatch[CONTROL_HISTORY];
  uint64_t epoch, start, nextSession;
  unsigned commandSlot, retiredSlot;
  int fd;
  bool started, failed;
} Server;

static void Event(void *context, int stream, uint64_t sequence, uint64_t now,
                  const char *text) {
  Server *s = context;
  if (s->failed)
    return;
  ViewFrame v = {.type = MODEL_EVENT,
                 .epoch = s->epoch,
                 .sequence = sequence,
                 .now = now,
                 .stream = stream};
  char line[NET_DATAGRAM_SIZE];
  if (strlen(text) >= sizeof(v.text)) {
    s->failed = true;
    return;
  }
  strcpy(v.text, text);
  if (!EventLine(line, sizeof(line), &v) || !WriteText(STDOUT_FILENO, line)) {
    s->failed = true;
    return;
  }
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i) {
    const Subscriber *sub = &s->subscribers[i];
    if (sub->nonce) {
      v.nonce = sub->nonce;
      (void)ViewSend(s->fd, &sub->address, &v);
    }
  }
}

static void Part(int fd, const Subscriber *sub, ViewFrame *v,
                 const char *format, ...) {
  va_list args;
  va_start(args, format);
  int n = vsnprintf(v->text, sizeof(v->text), format, args);
  va_end(args);
  if (n > 0 && (size_t)n < sizeof(v->text))
    (void)ViewSend(fd, &sub->address, v);
  ++v->part;
}

static void SendSnapshot(const Server *s, const Subscriber *sub) {
  const Config *c = &s->model.cfg;
  const Snapshot *view = &sub->snapshot;
  ViewFrame v = {.type = SNAP_PART,
                 .nonce = sub->nonce,
                 .epoch = s->epoch,
                 .sequence = view->sequence,
                 .now = view->now,
                 .request = sub->request,
                 .count = 2 + 2 * view->count + c->phaseCount};
  Part(s->fd, sub, &v, "META TIMING %u %u %u %u", c->tickMs, c->minGreen,
       c->maxGreen, c->clearance);
  for (unsigned i = 0; i < view->count; ++i) {
    const Stream *f = &c->streams[i];
    Part(s->fd, sub, &v, "META STREAM %u %s %u %u %u %u %u %" PRIu32, i,
         f->name, (unsigned)f->kind, (unsigned)f->direction,
         (unsigned)f->maneuver, f->capacity, f->crossingTicks, c->conflicts[i]);
  }
  for (unsigned i = 0; i < c->phaseCount; ++i)
    Part(s->fd, sub, &v, "META PHASE %u %s %" PRIu32, i, c->phases[i].name,
         c->phases[i].mask);
  Part(s->fd, sub, &v, "STATE %u %u %u %u %" PRIu64 " %u", view->phase,
       (unsigned)view->state, view->signals, view->active, view->passed,
       (unsigned)view->stop);
  for (unsigned i = 0; i < view->count; ++i) {
    const FlowView *f = &view->flows[i];
    Part(s->fd, sub, &v,
         "FLOW %u %u %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64
         " %" PRIu64 " %" PRIu64 " %" PRIu64 " %u",
         i, f->queued, f->headId, f->activeId, f->leaveAt, f->arrived,
         f->passed, f->refused, f->waitSum, f->waitMax, f->peak);
  }
}

static void Expire(Server *s, uint64_t now) {
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i)
    if (s->subscribers[i].nonce && now >= s->subscribers[i].expires)
      s->subscribers[i].nonce = 0;
}

static Subscriber *Watcher(Server *s, const struct sockaddr_in *address,
                           uint64_t nonce) {
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i) {
    Subscriber *sub = &s->subscribers[i];
    if (sub->nonce == nonce && NetSameAddress(&sub->address, address))
      return sub;
  }
  return NULL;
}

static Subscriber *Subscribe(Server *s, const struct sockaddr_in *address,
                             uint64_t nonce, uint64_t now) {
  for (unsigned i = 0; i < CONTROL_HISTORY; ++i)
    if (s->retiredWatch[i] == nonce)
      return NULL;
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i) {
    Subscriber *sub = &s->subscribers[i];
    if (!sub->nonce) {
      *sub = (Subscriber){
          .address = *address, .nonce = nonce, .markAt = now + WATCH_HEARTBEAT};
      return sub;
    }
  }
  Message reply = {.type = REJECT, .nonce = nonce, .body.reason = WATCH_LIMIT};
  (void)ProtocolSend(s->fd, address, &reply);
  return NULL;
}

static void Watch(Server *s, const struct sockaddr_in *address,
                  const Message *m, uint64_t now) {
  Expire(s, now);
  Subscriber *sub = Watcher(s, address, m->nonce);
  if (m->type != WATCH) {
    if (!sub || m->epoch != s->epoch)
      return;
    if (m->type == WATCH_BYE)
      sub->nonce = 0;
    else
      sub->expires = now + WATCH_LEASE;
    return;
  }
  if (!sub && m->request == 1)
    sub = Subscribe(s, address, m->nonce, now);
  if (!sub || m->request < sub->request)
    return;
  sub->expires = now + WATCH_LEASE;
  if (now < sub->snapshotAt)
    return;
  // Повтор запроса досылает части того же снимка, даже если модель
  // продвинулась.
  if (m->request > sub->request) {
    sub->request = m->request;
    ModelSnapshot(&s->model, &sub->snapshot);
  }
  sub->snapshotAt = now + SNAP_INTERVAL;
  SendSnapshot(s, sub);
}

static uint64_t Mark(Server *s, uint64_t now, uint64_t deadline) {
  ViewFrame v = {
      .type = WATERMARK, .epoch = s->epoch, .sequence = s->model.sequence};
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i) {
    Subscriber *sub = &s->subscribers[i];
    if (!sub->nonce)
      continue;
    if (now >= sub->markAt) {
      v.nonce = sub->nonce;
      (void)ViewSend(s->fd, &sub->address, &v);
      sub->markAt = now + WATCH_HEARTBEAT;
    }
    if (sub->markAt < deadline)
      deadline = sub->markAt;
    if (sub->expires < deadline)
      deadline = sub->expires;
  }
  return deadline;
}

static void Welcome(const Server *s, int fd, unsigned i) {
  const Config *c = &s->model.cfg;
  const Stream *f = &c->streams[i];
  const Worker *w = &s->workers[i];
  Message reply = {.type = WELCOME,
                   .nonce = w->nonce,
                   .epoch = s->epoch,
                   .session = w->session,
                   .body.generator = {i, c->seed, f->rate, f->kind,
                                      c->emergencyRate, c->tickMs}};
  (void)ProtocolSend(fd, &w->address, &reply);
}

static unsigned StreamIndex(const Config *c, const char *name) {
  unsigned i = 0;
  while (i < c->streamCount && strcmp(c->streams[i].name, name))
    ++i;
  return i;
}

static void Register(Server *s, int fd, const struct sockaddr_in *address,
                     const Message *m, uint64_t now) {
  const Config *c = &s->model.cfg;
  unsigned i = StreamIndex(c, m->body.stream);
  Message reply = {
      .type = REJECT, .nonce = m->nonce, .body.reason = UNKNOWN_STREAM};
  if (i == c->streamCount) {
    (void)ProtocolSend(fd, address, &reply);
    return;
  }
  Worker *w = &s->workers[i];
  if (w->disabled || w->retired == m->nonce) {
    reply.body.reason = STREAM_DISABLED;
    (void)ProtocolSend(fd, address, &reply);
    return;
  }
  if (w->nonce &&
      (w->nonce != m->nonce || !NetSameAddress(&w->address, address))) {
    reply.body.reason = STREAM_BUSY;
    (void)ProtocolSend(fd, address, &reply);
    return;
  }
  if (!w->nonce) {
    if (s->nextSession == UINT64_MAX) {
      s->failed = true;
      return;
    }
    w->nonce = m->nonce;
    w->address = *address;
    w->session = ++s->nextSession;
  }
  if (s->started) {
    Welcome(s, fd, i);
    return;
  }
  for (unsigned j = 0; j < c->streamCount; ++j)
    if (!s->workers[j].nonce)
      return;
  s->start = now;
  s->started = true;
  for (unsigned j = 0; j < c->streamCount; ++j)
    Welcome(s, fd, j);
}

static void Request(Server *s, int fd, const struct sockaddr_in *address,
                    const Message *m, uint64_t now) {
  if (!s->started || m->epoch != s->epoch)
    return;
  unsigned i = 0;
  while (i < s->model.cfg.streamCount && s->workers[i].session != m->session)
    ++i;
  if (i == s->model.cfg.streamCount)
    return;
  Worker *w = &s->workers[i];
  if (!w->nonce || !NetSameAddress(&w->address, address))
    return;
  bool arrival = m->type == ARRIVE;
  MessageType replyType = arrival ? RESULT : PONG;
  uint64_t previous = w->reply.request;
  // Пока клиент ждёт ответ, новый номер он не отправляет. Поэтому достаточно
  // хранить результат последнего запроса для каждой роли.
  if (m->request == previous) {
    if (w->reply.type == replyType &&
        (!arrival || m->body.emergency == w->emergency))
      (void)ProtocolSend(fd, address, &w->reply);
    return;
  }
  if (previous == UINT64_MAX || m->request != previous + 1)
    return;

  Model *model = &s->model;
  ModelAdvance(model, now - s->start);
  if (model->stop || s->failed || interrupted)
    return;
  w->reply = (Message){.type = replyType,
                       .epoch = s->epoch,
                       .session = m->session,
                       .request = m->request};
  if (arrival) {
    w->emergency = m->body.emergency;
    w->reply.body.accepted = ModelArrive(model, i, w->emergency, model->now);
    ModelAdvance(model, model->now);
  }
  (void)ProtocolSend(fd, address, &w->reply);
}

static bool PeerError(int error) {
  return error == ECONNREFUSED || error == ECONNRESET ||
         error == EHOSTUNREACH || error == ENETUNREACH || error == ENETDOWN ||
         error == ETIMEDOUT || error == EMSGSIZE || error == ENOBUFS ||
         error == EPROTO || error == EACCES;
}

static bool Receive(Server *s, int fd) {
  // Даже непрерывный входящий трафик регулярно уступает время модели.
  for (unsigned i = 0; i < 32 && !interrupted && !s->failed && !s->model.stop;
       ++i) {
    Datagram packet;
    NetResult result = NetReceive(fd, &packet);
    if (result == NET_AGAIN)
      break;
    if (result == NET_ERROR)
      return PeerError(errno);
    Message m;
    if (result != NET_OK || !ProtocolDecode(&m, packet.data, packet.size))
      continue;
    uint64_t now;
    if (!NetNow(&now))
      return false;
    if (m.type == HELLO)
      Register(s, fd, &packet.peer, &m, now);
    else if (m.type == ARRIVE || m.type == PING)
      Request(s, fd, &packet.peer, &m, now);
    else if (m.type == WATCH || m.type == WATCH_KEEP || m.type == WATCH_BYE)
      Watch(s, &packet.peer, &m, now);
  }
  return true;
}

static bool Append(ControlReply *reply, const char *format, ...) {
  size_t used = strlen(reply->text);
  va_list args;
  va_start(args, format);
  int n =
      vsnprintf(reply->text + used, sizeof(reply->text) - used, format, args);
  va_end(args);
  return n >= 0 && (size_t)n < sizeof(reply->text) - used;
}

static bool List(const Server *s, ControlReply *reply) {
  strcpy(reply->text, "workers");
  for (unsigned i = 0; i < s->model.cfg.streamCount; ++i) {
    const Worker *w = &s->workers[i];
    if (!Append(reply, " %s=%s", s->model.cfg.streams[i].name,
                w->disabled  ? "off"
                : w->session ? "active"
                             : "idle"))
      return false;
  }
  if (!Append(reply, " | observers"))
    return false;
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i)
    if (s->subscribers[i].nonce &&
        !Append(reply, " %" PRIu64, s->subscribers[i].nonce))
      return false;
  return true;
}

static bool Unwatch(Server *s, uint64_t nonce) {
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i) {
    Subscriber *sub = &s->subscribers[i];
    if (sub->nonce != nonce)
      continue;
    Message message = {.type = UNSUB, .epoch = s->epoch, .nonce = nonce};
    (void)ProtocolSend(s->fd, &sub->address, &message);
    s->retiredWatch[s->retiredSlot++ % CONTROL_HISTORY] = nonce;
    sub->nonce = 0;
    return true;
  }
  return false;
}

static void ApplyControl(Server *s, const ControlCommand *command,
                         ControlReply *reply) {
  if (command->action == CTL_LIST) {
    if (List(s, reply))
      return;
    strcpy(reply->text, "Список клиентов не поместился в ответ");
  } else if (command->action == CTL_UNWATCH) {
    if (Unwatch(s, command->nonce)) {
      strcpy(reply->text, "Наблюдатель отключён");
      return;
    }
    strcpy(reply->text, "Наблюдатель не найден");
  } else {
    unsigned i = StreamIndex(&s->model.cfg, command->stream);
    if (i < s->model.cfg.streamCount) {
      Worker *w = &s->workers[i];
      if (command->action == CTL_OFF) {
        if (w->session) {
          Message message = {
              .type = KICK, .epoch = s->epoch, .session = w->session};
          (void)ProtocolSend(s->fd, &w->address, &message);
          *w = (Worker){.retired = w->nonce};
        }
        w->disabled = true;
        strcpy(reply->text, "Направление отключено");
      } else {
        w->disabled = false;
        strcpy(reply->text, "Подключение направления разрешено");
      }
      return;
    }
    strcpy(reply->text, "Неизвестное направление");
  }
  reply->failed = true;
}

static bool ReceiveControl(Server *s, int fd) {
  for (unsigned i = 0; i < 8 && !interrupted; ++i) {
    Datagram packet;
    NetResult result = NetReceive(fd, &packet);
    if (result == NET_AGAIN)
      break;
    if (result == NET_ERROR)
      return PeerError(errno);
    ControlCommand command;
    if (result != NET_OK ||
        ntohl(packet.peer.sin_addr.s_addr) != UINT32_C(0x7f000001) ||
        !ControlDecode(&command, &packet))
      continue;
    unsigned found = 0;
    while (found < CONTROL_HISTORY &&
           (s->commands[found].reply.request != command.request ||
            !NetSameAddress(&s->commands[found].address, &packet.peer)))
      ++found;
    if (found == CONTROL_HISTORY) {
      found = s->commandSlot++ % CONTROL_HISTORY;
      AdminRecord *record = &s->commands[found];
      *record = (AdminRecord){.address = packet.peer,
                              .reply.request = command.request};
      ApplyControl(s, &command, &record->reply);
    }
    (void)ControlRespond(fd, &packet.peer, &s->commands[found].reply);
  }
  return true;
}

static uint64_t ModelWakeAt(const Server *s) {
  const Model *m = &s->model;
  uint64_t next = m->now + m->tick - m->now % m->tick;
  if (m->display < next)
    next = m->display;
  for (unsigned i = 0; i < m->cfg.streamCount; ++i)
    if (m->flows[i].active.id && m->flows[i].leaveAt < next)
      next = m->flows[i].leaveAt;
  uint64_t duration = m->cfg.clearance * m->tick;
  if (m->state == GREEN) {
    duration = m->cfg.minGreen * m->tick;
    if (m->now - m->since >= duration)
      duration = m->cfg.maxGreen * m->tick;
  }
  if ((m->state == GREEN || m->state == CLEARANCE) &&
      m->since + duration < next)
    next = m->since + duration;
  return s->start + next;
}

static bool SocketReady(int fd, short events) {
  if (events & (POLLHUP | POLLNVAL)) {
    errno = EIO;
    return false;
  }
  if (events & POLLERR) {
    // Асинхронная ошибка ранее отправленного UDP-пакета относится к адресату.
    int error = 0;
    socklen_t size = sizeof(error);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &size) < 0)
      return false;
    if (error && !PeerError(error)) {
      errno = error;
      return false;
    }
  }
  return true;
}

static bool Run(Server *s, int control) {
  struct pollfd ready[] = {{.fd = s->fd, .events = POLLIN},
                           {.fd = control, .events = POLLIN}};
  while (!s->failed && !s->model.stop && !interrupted) {
    uint64_t now;
    if (!NetNow(&now))
      return false;
    Expire(s, now);
    if (s->started)
      ModelAdvance(&s->model, now - s->start);
    else if (now >= s->epoch + STARTUP_TIMEOUT) {
      errno = ETIMEDOUT;
      return false;
    }
    if (s->failed || s->model.stop || interrupted)
      break;
    uint64_t deadline =
        s->started ? ModelWakeAt(s) : s->epoch + STARTUP_TIMEOUT;
    int result = NetWait(ready, 2, Mark(s, now, deadline));
    if (result < 0 && errno != EINTR)
      return false;
    if (result > 0) {
      if (!SocketReady(control, ready[1].revents) ||
          ((ready[1].revents & POLLIN) && !ReceiveControl(s, control)))
        return false;
      if (!SocketReady(s->fd, ready[0].revents) ||
          ((ready[0].revents & POLLIN) && !Receive(s, s->fd)))
        return false;
    }
  }
  return true;
}

typedef struct PendingStop {
  const struct sockaddr_in *address;
  uint64_t nonce, session;
} PendingStop;

static bool Acknowledge(Server *s, PendingStop *peers, unsigned count,
                        unsigned *pending) {
  for (unsigned n = 0; n < 32 && *pending; ++n) {
    Datagram packet;
    NetResult result = NetReceive(s->fd, &packet);
    if (result == NET_AGAIN)
      break;
    if (result == NET_ERROR)
      return PeerError(errno);
    Message reply;
    if (result != NET_OK || !ProtocolDecode(&reply, packet.data, packet.size) ||
        reply.type != STOP_ACK || reply.epoch != s->epoch)
      continue;
    for (unsigned i = 0; i < count; ++i) {
      PendingStop *p = &peers[i];
      if (p->address && p->nonce == reply.nonce &&
          p->session == reply.session &&
          NetSameAddress(p->address, &packet.peer)) {
        p->address = NULL;
        --*pending;
        break;
      }
    }
  }
  return true;
}

static bool Drain(Server *s, StopNotice notice) {
  uint64_t now;
  if (!NetNow(&now))
    return false;
  Expire(s, now);
  PendingStop peers[MAX_STREAMS + MAX_OBSERVERS];
  unsigned count = 0;
  for (unsigned i = 0; i < s->model.cfg.streamCount; ++i) {
    Worker *w = &s->workers[i];
    if (w->session)
      peers[count++] = (PendingStop){&w->address, w->nonce, w->session};
  }
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i) {
    Subscriber *sub = &s->subscribers[i];
    if (sub->nonce)
      peers[count++] = (PendingStop){&sub->address, sub->nonce, 0};
  }

  uint64_t until = now + STOP_BUDGET, next = now;
  unsigned pending = count;
  struct pollfd ready = {.fd = s->fd, .events = POLLIN};
  while (pending) {
    if (!NetNow(&now))
      return false;
    if (now >= until)
      return true;
    if (now >= next) {
      for (unsigned i = 0; i < count; ++i) {
        const PendingStop *p = &peers[i];
        if (p->address) {
          Message message = {.type = STOP_NOTICE,
                             .epoch = s->epoch,
                             .session = p->session,
                             .nonce = p->nonce,
                             .body.stop = notice};
          (void)ProtocolSend(s->fd, p->address, &message);
        }
      }
      next = now + STOP_RETRY;
    }
    int result = NetDrainWait(&ready, 1, next < until ? next : until);
    if (result < 0 && errno != EINTR)
      return false;
    if (result > 0 &&
        (!SocketReady(s->fd, ready.revents) ||
         ((ready.revents & POLLIN) && !Acknowledge(s, peers, count, &pending))))
      return false;
  }
  return true;
}

int main(int argc, char **argv) {
  struct sockaddr_in address, local;
  if ((argc != 4 && argc != 5) || !NetAddress(&address, argv[1], argv[2]) ||
      (argc == 5 && !NetAddress(&local, "127.0.0.1", argv[4]))) {
    fprintf(
        stderr,
        "Использование: crossroad_server BIND_IP PORT CONFIG [CONTROL_PORT]\n");
    return 2;
  }
  Config config;
  if (!ConfigLoad(&config, argv[3]))
    return 2;
  Server server = {0};
  if (!NetSignals() || !NetNow(&server.epoch)) {
    perror("Инициализация сервера");
    return 1;
  }
  if (!server.epoch)
    server.epoch = 1;
  int fd = NetOpen(&address);
  if (fd < 0) {
    perror("Открытие UDP-сокета");
    return 1;
  }
  server.fd = fd;
  int control = argc == 5 ? NetOpen(&local) : -1;
  if (argc == 5 && control < 0) {
    perror("Открытие локального порта управления");
    (void)close(fd);
    return 1;
  }
  int flags = fcntl(STDOUT_FILENO, F_GETFL);
  if (flags < 0 || fcntl(STDOUT_FILENO, F_SETFL, flags | O_NONBLOCK) < 0) {
    perror("stdout");
    if (control >= 0)
      (void)close(control);
    (void)close(fd);
    return 1;
  }
  ModelInit(&server.model, &config, Event, &server);
  bool ok = Run(&server, control);
  if (!ok)
    perror("Работа UDP-сервера");
  if (!server.model.stop)
    ModelStop(&server.model, interrupted && ok ? SIGNAL : ERROR,
              interrupted && ok ? (unsigned)interrupted : 0);
  if (server.failed)
    fprintf(stderr, "Ошибка записи журнала в stdout\n");
  StopNotice notice = {
      .sequence = server.model.sequence,
      .reason = !ok || server.failed ? ERROR : server.model.stop,
      .signo = ok && !server.failed && server.model.stop == SIGNAL
                   ? server.model.signo
                   : 0};
  if (!Drain(&server, notice)) {
    perror("Отправка STOP");
    ok = false;
  }
  if (close(fd) < 0)
    ok = false;
  if (control >= 0 && close(control) < 0)
    ok = false;
  if (fcntl(STDOUT_FILENO, F_SETFL, flags) < 0)
    ok = false;
  return ok ? StopStatus(notice.reason, notice.signo) : 1;
}
