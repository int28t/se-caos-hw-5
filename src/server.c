#include "protocol.h"
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#define STARTUP_TIMEOUT (10000 * NS)

typedef struct Worker {
  struct sockaddr_in address;
  uint64_t nonce;
  Message reply;
  bool emergency;
} Worker;

typedef struct Server {
  Model model;
  Worker workers[MAX_STREAMS];
  uint64_t epoch, start;
  bool started, failed;
} Server;

static void Event(void *context, int stream, uint64_t sequence, uint64_t now,
                  const char *text) {
  Server *s = context;
  if (s->failed)
    return;
  char line[1024];
  int n = snprintf(line, sizeof(line), "EVENT %" PRIu64 " %" PRIu64 " %d %s\n",
                   sequence, now, stream, text);
  if (n <= 0 || (size_t)n >= sizeof(line) || !WriteText(STDOUT_FILENO, line))
    s->failed = true;
}

static void Welcome(const Server *s, int fd, unsigned i) {
  const Config *c = &s->model.cfg;
  const Stream *f = &c->streams[i];
  const Worker *w = &s->workers[i];
  Message reply = {.type = WELCOME,
                   .nonce = w->nonce,
                   .epoch = s->epoch,
                   .session = i + 1,
                   .body.generator = {i, c->seed, f->rate, f->kind,
                                      c->emergencyRate, c->tickMs}};
  (void)ProtocolSend(fd, &w->address, &reply);
}

static void Register(Server *s, int fd, const struct sockaddr_in *address,
                     const Message *m, uint64_t now) {
  const Config *c = &s->model.cfg;
  unsigned i = 0;
  while (i < c->streamCount && strcmp(c->streams[i].name, m->body.stream))
    ++i;
  Message reply = {
      .type = REJECT, .nonce = m->nonce, .body.reason = UNKNOWN_STREAM};
  if (i == c->streamCount) {
    (void)ProtocolSend(fd, address, &reply);
    return;
  }
  Worker *w = &s->workers[i];
  if (w->nonce &&
      (w->nonce != m->nonce || !NetSameAddress(&w->address, address))) {
    reply.body.reason = STREAM_BUSY;
    (void)ProtocolSend(fd, address, &reply);
    return;
  }
  w->nonce = m->nonce;
  w->address = *address;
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
  if (!s->started || m->epoch != s->epoch ||
      m->session > s->model.cfg.streamCount)
    return;
  unsigned i = (unsigned)m->session - 1;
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

static bool Receive(Server *s, int fd) {
  // Даже непрерывный входящий трафик регулярно уступает время модели.
  for (unsigned i = 0; i < 32 && !interrupted && !s->failed && !s->model.stop;
       ++i) {
    Datagram packet;
    NetResult result = NetReceive(fd, &packet);
    if (result == NET_AGAIN)
      break;
    if (result == NET_ERROR)
      return false;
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
  }
  return true;
}

static uint64_t WakeAt(const Server *s) {
  if (!s->started)
    return s->epoch + STARTUP_TIMEOUT;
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

static bool Run(Server *s, int fd) {
  struct pollfd ready = {.fd = fd, .events = POLLIN};
  while (!s->failed && !s->model.stop && !interrupted) {
    uint64_t now;
    if (!NetNow(&now))
      return false;
    if (s->started)
      ModelAdvance(&s->model, now - s->start);
    else if (now >= s->epoch + STARTUP_TIMEOUT) {
      errno = ETIMEDOUT;
      return false;
    }
    if (s->failed || s->model.stop || interrupted)
      break;
    int result = NetWait(&ready, 1, WakeAt(s));
    if (result < 0 && errno != EINTR)
      return false;
    if (result > 0) {
      if (ready.revents & (POLLERR | POLLHUP | POLLNVAL)) {
        errno = EIO;
        return false;
      }
      if (!Receive(s, fd))
        return false;
    }
  }
  return true;
}

int main(int argc, char **argv) {
  struct sockaddr_in address;
  if (argc != 4 || !NetAddress(&address, argv[1], argv[2])) {
    fprintf(stderr, "Использование: crossroad_server BIND_IP PORT CONFIG\n");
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
  int flags = fcntl(STDOUT_FILENO, F_GETFL);
  if (flags < 0 || fcntl(STDOUT_FILENO, F_SETFL, flags | O_NONBLOCK) < 0) {
    perror("stdout");
    (void)close(fd);
    return 1;
  }
  ModelInit(&server.model, &config, Event, &server);
  bool ok = Run(&server, fd);
  if (!ok)
    perror("Работа UDP-сервера");
  if (!server.model.stop)
    ModelStop(&server.model, interrupted && ok ? SIGNAL : ERROR,
              interrupted && ok ? (unsigned)interrupted : 0);
  if (server.failed)
    fprintf(stderr, "Ошибка записи журнала в stdout\n");
  if (close(fd) < 0)
    ok = false;
  if (fcntl(STDOUT_FILENO, F_SETFL, flags) < 0)
    ok = false;
  if (!ok || server.failed || server.model.stop == ERROR)
    return 1;
  if (server.model.stop == SIGNAL)
    return 128 + (int)server.model.signo;
  return server.model.stop == UNREACHABLE ? 3 : 0;
}
