#include "protocol.h"
#include "shutdown.h"
#include <errno.h>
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
#define SNAP_TEXT_SIZE 224

typedef struct Peer {
  struct sockaddr_in address;
  uint64_t nonce, session;
} Peer;

typedef struct Worker {
  Peer peer;
  uint64_t retired;
  Message reply;
  bool emergency, disabled;
} Worker;

typedef struct Subscriber {
  Peer peer;
  char parts[VIEW_PARTS][SNAP_TEXT_SIZE];
  uint64_t request, markAt, snapshotAt, expires, sequence, time;
  unsigned count;
} Subscriber;

typedef struct AdminRecord {
  struct sockaddr_in address;
  Message reply;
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
  Message v = {
      .type = MODEL_EVENT,
      .epoch = s->epoch,
      .body.view = {.sequence = sequence, .now = now, .stream = stream}};
  char line[NET_DATAGRAM_SIZE];
  if (strlen(text) >= sizeof(v.body.view.text)) {
    s->failed = true;
    return;
  }
  strcpy(v.body.view.text, text);
  if (!EventLine(line, sizeof(line), &v.body.view) ||
      !WriteText(STDOUT_FILENO, line)) {
    s->failed = true;
    return;
  }
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i) {
    const Subscriber *sub = &s->subscribers[i];
    if (sub->peer.nonce) {
      v.nonce = sub->peer.nonce;
      (void)ProtocolSend(s->fd, &sub->peer.address, &v);
    }
  }
}

static void Part(Subscriber *sub, const char *format, ...) {
  char *text = sub->parts[sub->count++];
  va_list args;
  va_start(args, format);
  int n = vsnprintf(text, SNAP_TEXT_SIZE, format, args);
  va_end(args);
  if (n <= 0 || n >= SNAP_TEXT_SIZE)
    *text = 0;
}

static void Capture(Subscriber *sub, const Model *m) {
  const Config *c = &m->cfg;
  sub->count = 0;
  sub->sequence = m->sequence;
  sub->time = m->now;
  Part(sub, "META TIMING %u %u %u %u", c->tickMs, c->minGreen, c->maxGreen,
       c->clearance);
  for (unsigned i = 0; i < c->streamCount; ++i) {
    const Stream *f = &c->streams[i];
    Part(sub, "META STREAM %u %s %u %u %u %u %u %" PRIu32, i, f->name,
         (unsigned)f->kind, (unsigned)f->direction, (unsigned)f->maneuver,
         f->capacity, f->crossingTicks, c->conflicts[i]);
  }
  for (unsigned i = 0; i < c->phaseCount; ++i)
    Part(sub, "META PHASE %u %s %" PRIu32, i, c->phases[i].name,
         c->phases[i].mask);
  Part(sub, "STATE %u %u %u %u %" PRIu64 " %u", m->phase, (unsigned)m->state,
       m->signals, m->active, m->passed, (unsigned)m->stop);
  for (unsigned i = 0; i < c->streamCount; ++i) {
    const Flow *f = &m->flows[i];
    Part(sub,
         "FLOW %u %u %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64
         " %" PRIu64 " %" PRIu64 " %" PRIu64 " %u",
         i, f->count, f->count ? f->queue[f->head].id : 0, f->active.id,
         f->active.id ? f->leaveAt : 0, f->arrived, f->passed, f->refused,
         f->waitSum, f->waitMax, f->peak);
  }
}

static void SendSnapshot(const Server *s, const Subscriber *sub) {
  Message message = {.type = SNAP_PART,
                     .nonce = sub->peer.nonce,
                     .epoch = s->epoch,
                     .request = sub->request,
                     .body.view = {.sequence = sub->sequence,
                                   .now = sub->time,
                                   .count = sub->count}};
  ViewFrame *v = &message.body.view;
  for (; v->part < v->count; ++v->part) {
    strcpy(v->text, sub->parts[v->part]);
    (void)ProtocolSend(s->fd, &sub->peer.address, &message);
  }
}

static void Expire(Server *s, uint64_t now) {
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i)
    if (s->subscribers[i].peer.nonce && now >= s->subscribers[i].expires)
      s->subscribers[i].peer.nonce = 0;
}

static Subscriber *Watcher(Server *s, const struct sockaddr_in *address,
                           uint64_t nonce) {
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i) {
    Subscriber *sub = &s->subscribers[i];
    if (sub->peer.nonce == nonce && NetSameAddress(&sub->peer.address, address))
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
    if (!sub->peer.nonce) {
      *sub = (Subscriber){.peer = {*address, nonce, 0},
                          .markAt = now + WATCH_HEARTBEAT};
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
      sub->peer.nonce = 0;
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
    Capture(sub, &s->model);
  }
  sub->snapshotAt = now + SNAP_INTERVAL;
  SendSnapshot(s, sub);
}

static uint64_t Mark(Server *s, uint64_t now, uint64_t deadline) {
  Message v = {.type = WATERMARK,
               .epoch = s->epoch,
               .body.view.sequence = s->model.sequence};
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i) {
    Subscriber *sub = &s->subscribers[i];
    if (!sub->peer.nonce)
      continue;
    if (now >= sub->markAt) {
      v.nonce = sub->peer.nonce;
      (void)ProtocolSend(s->fd, &sub->peer.address, &v);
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
                   .nonce = w->peer.nonce,
                   .epoch = s->epoch,
                   .session = w->peer.session,
                   .body.generator = {i, c->seed, f->rate, f->kind,
                                      c->emergencyRate, c->tickMs}};
  (void)ProtocolSend(fd, &w->peer.address, &reply);
}

static void Register(Server *s, int fd, const struct sockaddr_in *address,
                     const Message *m, uint64_t now) {
  const Config *c = &s->model.cfg;
  int i = ConfigStream(c, m->body.stream);
  Worker *w = i < 0 ? NULL : &s->workers[i];
  unsigned reason = 0;
  if (!w)
    reason = UNKNOWN_STREAM;
  else if (w->disabled || w->retired == m->nonce)
    reason = STREAM_DISABLED;
  else if (w->peer.nonce && (w->peer.nonce != m->nonce ||
                             !NetSameAddress(&w->peer.address, address)))
    reason = STREAM_BUSY;
  if (reason) {
    Message reply = {.type = REJECT, .nonce = m->nonce, .body.reason = reason};
    (void)ProtocolSend(fd, address, &reply);
    return;
  }
  if (!w->peer.nonce) {
    if (s->nextSession == UINT64_MAX) {
      s->failed = true;
      return;
    }
    w->peer.nonce = m->nonce;
    w->peer.address = *address;
    w->peer.session = ++s->nextSession;
  }
  if (s->started) {
    Welcome(s, fd, (unsigned)i);
    return;
  }
  for (unsigned j = 0; j < c->streamCount; ++j)
    if (!s->workers[j].peer.nonce)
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
  while (i < s->model.cfg.streamCount &&
         s->workers[i].peer.session != m->session)
    ++i;
  if (i == s->model.cfg.streamCount)
    return;
  Worker *w = &s->workers[i];
  if (!w->peer.nonce || !NetSameAddress(&w->peer.address, address))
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
                w->disabled       ? "off"
                : w->peer.session ? "active"
                                  : "idle"))
      return false;
  }
  if (!Append(reply, " | observers"))
    return false;
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i)
    if (s->subscribers[i].peer.nonce &&
        !Append(reply, " %" PRIu64, s->subscribers[i].peer.nonce))
      return false;
  return true;
}

static bool Unwatch(Server *s, uint64_t nonce) {
  for (unsigned i = 0; i < MAX_OBSERVERS; ++i) {
    Subscriber *sub = &s->subscribers[i];
    if (sub->peer.nonce != nonce)
      continue;
    Message message = {.type = UNSUB, .epoch = s->epoch, .nonce = nonce};
    (void)ProtocolSend(s->fd, &sub->peer.address, &message);
    s->retiredWatch[s->retiredSlot++ % CONTROL_HISTORY] = nonce;
    sub->peer.nonce = 0;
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
    reply->failed = !Unwatch(s, command->nonce);
    strcpy(reply->text,
           reply->failed ? "Наблюдатель не найден" : "Наблюдатель отключён");
    return;
  } else {
    int i = ConfigStream(&s->model.cfg, command->stream);
    if (i >= 0) {
      Worker *w = &s->workers[i];
      bool disabled = command->action == CTL_OFF;
      if (disabled && w->peer.session) {
        Message message = {
            .type = KICK, .epoch = s->epoch, .session = w->peer.session};
        (void)ProtocolSend(s->fd, &w->peer.address, &message);
        *w = (Worker){.retired = w->peer.nonce};
      }
      w->disabled = disabled;
      strcpy(reply->text, disabled ? "Направление отключено"
                                   : "Подключение направления разрешено");
      return;
    }
    strcpy(reply->text, "Неизвестное направление");
  }
  reply->failed = true;
}

static void Control(Server *s, int fd, const struct sockaddr_in *address,
                    const Message *command) {
  if (command->type != ADMIN_REQUEST ||
      ntohl(address->sin_addr.s_addr) != UINT32_C(0x7f000001))
    return;
  unsigned found = 0;
  while (found < CONTROL_HISTORY &&
         (s->commands[found].reply.request != command->request ||
          !NetSameAddress(&s->commands[found].address, address)))
    ++found;
  if (found == CONTROL_HISTORY) {
    found = s->commandSlot++ % CONTROL_HISTORY;
    AdminRecord *record = &s->commands[found];
    *record = (AdminRecord){
        .address = *address,
        .reply = {.type = ADMIN_REPLY, .request = command->request}};
    ApplyControl(s, &command->body.command, &record->reply.body.control);
  }
  (void)ProtocolSend(fd, address, &s->commands[found].reply);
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

static Peer *PeerAt(Server *s, unsigned i) {
  return i < MAX_STREAMS ? &s->workers[i].peer
                         : &s->subscribers[i - MAX_STREAMS].peer;
}

static void Acknowledge(Server *s, const struct sockaddr_in *address,
                        const Message *reply) {
  if (reply->type != STOP_ACK || reply->epoch != s->epoch)
    return;
  for (unsigned i = 0; i < MAX_STREAMS + MAX_OBSERVERS; ++i) {
    Peer *p = PeerAt(s, i);
    if (p->nonce == reply->nonce && p->session == reply->session &&
        NetSameAddress(&p->address, address)) {
      p->nonce = 0;
      return;
    }
  }
}

static bool Receive(Server *s, int fd) {
  bool draining = s->model.stop != RUNNING, admin = fd != s->fd;
  // За один проход обрабатываем только ограниченную пачку пакетов.
  for (unsigned i = 0; i < (admin ? 8u : 32u); ++i) {
    if (!draining && (interrupted || s->failed || s->model.stop))
      break;
    Datagram packet;
    NetResult result = NetReceive(fd, &packet);
    if (result == NET_AGAIN)
      break;
    if (result == NET_ERROR)
      return PeerError(errno);
    Message message;
    if (result != NET_OK || !ProtocolDecode(&message, packet.data, packet.size))
      continue;
    if (draining) {
      Acknowledge(s, &packet.peer, &message);
    } else if (admin) {
      Control(s, fd, &packet.peer, &message);
    } else {
      uint64_t now;
      if (!NetNow(&now))
        return false;
      if (message.type == HELLO)
        Register(s, fd, &packet.peer, &message, now);
      else if (message.type == ARRIVE || message.type == PING)
        Request(s, fd, &packet.peer, &message, now);
      else if (message.type == WATCH || message.type == WATCH_KEEP ||
               message.type == WATCH_BYE)
        Watch(s, &packet.peer, &message, now);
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
    int result = NetWait(ready, 2, Mark(s, now, deadline), true);
    if (result < 0 && errno != EINTR)
      return false;
    if (result > 0) {
      if (!SocketReady(control, ready[1].revents) ||
          ((ready[1].revents & POLLIN) && !Receive(s, control)))
        return false;
      if (!SocketReady(s->fd, ready[0].revents) ||
          ((ready[0].revents & POLLIN) && !Receive(s, s->fd)))
        return false;
    }
  }
  return true;
}

static bool Drain(Server *s, StopNotice notice) {
  uint64_t now;
  if (!NetNow(&now))
    return false;
  Expire(s, now);
  uint64_t until = now + STOP_BUDGET, next = now;
  struct pollfd ready = {.fd = s->fd, .events = POLLIN};
  Message message = {
      .type = STOP_NOTICE, .epoch = s->epoch, .body.stop = notice};
  for (;;) {
    if (!NetNow(&now))
      return false;
    if (now >= until)
      return true;
    if (now >= next) {
      bool pending = false;
      for (unsigned i = 0; i < MAX_STREAMS + MAX_OBSERVERS; ++i) {
        const Peer *p = PeerAt(s, i);
        if (!p->nonce)
          continue;
        message.nonce = p->nonce;
        message.session = p->session;
        (void)ProtocolSend(s->fd, &p->address, &message);
        pending = true;
      }
      if (!pending)
        return true;
      next = now + STOP_RETRY;
    }
    int result = NetWait(&ready, 1, next < until ? next : until, false);
    if (result < 0 && errno != EINTR)
      return false;
    if (result > 0 && (!SocketReady(s->fd, ready.revents) ||
                       ((ready.revents & POLLIN) && !Receive(s, s->fd))))
      return false;
  }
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
  int flags = OutputNonblocking();
  if (flags < 0) {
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
  if (control >= 0 && close(control) < 0)
    ok = false;
  return NetConsoleClose(fd, flags,
                         ok ? StopStatus(notice.reason, notice.signo) : 1);
}
