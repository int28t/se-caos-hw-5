#include "protocol.h"
#include "shutdown.h"
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#define RETRY (100 * NS)
#define HEARTBEAT (250 * NS)
#define TIMEOUT (1500 * NS)
#define STARTUP_TIMEOUT (10000 * NS)

typedef struct Client {
  Message request;
  GeneratorConfig config;
  uint64_t start, lastReply, nextTick, sendAt;
  bool pending;
} Client;

static unsigned Random(const GeneratorConfig *g, uint64_t tick, unsigned draw) {
  uint64_t x =
      g->seed + UINT64_C(0x9e3779b97f4a7c15) *
                    (g->index * UINT64_C(0x100000000) + 2 * tick + draw + 1);
  x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
  x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
  return (unsigned)((x ^ (x >> 31)) % 1000);
}

static bool Generate(Client *c, uint64_t now) {
  bool arrival = false, emergency = false;
  if (c->config.rate && now >= c->nextTick) {
    uint64_t interval = c->config.tickMs * NS, elapsed = now - c->start;
    // После задержки связи рассматривается текущий такт, без пачки старых
    // прибытий.
    c->nextTick = now + interval - elapsed % interval;
    uint64_t tick = elapsed / interval;
    arrival = Random(&c->config, tick, 0) < c->config.rate;
    emergency = arrival && c->config.kind == CAR &&
                Random(&c->config, tick, 1) < c->config.emergencyRate;
  }
  if (!arrival && now - c->lastReply < HEARTBEAT)
    return true;
  if (c->request.request == UINT64_MAX) {
    errno = EOVERFLOW;
    return false;
  }
  ++c->request.request;
  c->request.type = arrival ? ARRIVE : PING;
  c->request.body.emergency = emergency;
  c->sendAt = now;
  c->pending = true;
  return true;
}

static int Reply(Client *c, const Message *m, const char *stream,
                 uint64_t now) {
  char line[160];
  int n;
  if (!c->request.epoch) {
    if (m->nonce != c->request.nonce ||
        (m->type != REJECT && m->type != WELCOME))
      return 0;
    if (m->type == REJECT) {
      const char *reason = "направление уже занято";
      if (m->body.reason == UNKNOWN_STREAM)
        reason = "неизвестное направление";
      else if (m->body.reason == STREAM_DISABLED)
        reason = "направление отключено";
      fprintf(stderr, "%s: %s\n", stream, reason);
      return 2;
    }
    c->config = m->body.generator;
    c->request =
        (Message){.epoch = m->epoch, .session = m->session, .nonce = m->nonce};
    c->start = c->nextTick = now;
    n = snprintf(line, sizeof(line), "Регистрация: поток=%s\n", stream);
  } else {
    MessageType expected = c->request.type == ARRIVE ? RESULT : PONG;
    if (!c->pending || m->type != expected || m->epoch != c->request.epoch ||
        m->session != c->request.session || m->request != c->request.request)
      return 0;
    n = 0;
    if (m->type == RESULT)
      n = snprintf(line, sizeof(line),
                   "Прибытие: поток=%s запрос=%" PRIu64
                   " экстренный=%u принят=%u\n",
                   stream, m->request, (unsigned)c->request.body.emergency,
                   (unsigned)m->body.accepted);
  }
  c->lastReply = now;
  c->pending = false;
  if (n < 0 || (size_t)n >= sizeof(line) ||
      (n && !WriteText(STDOUT_FILENO, line))) {
    perror("stdout");
    return 1;
  }
  return 0;
}

static int Run(Client *c, int fd, const struct sockaddr_in *address,
               const char *stream) {
  struct pollfd ready = {.fd = fd, .events = POLLIN};
  while (!interrupted) {
    uint64_t now;
    if (!NetNow(&now))
      break;
    uint64_t timeout = c->request.epoch ? TIMEOUT : STARTUP_TIMEOUT;
    if (now - c->lastReply >= timeout) {
      fprintf(stderr, "%s: таймаут связи с сервером\n", stream);
      return 1;
    }
    if (!c->pending && !Generate(c, now))
      break;
    if (c->pending && now >= c->sendAt) {
      if (ProtocolSend(fd, address, &c->request) == NET_ERROR)
        break;
      c->sendAt = now + RETRY;
    }
    uint64_t deadline = c->lastReply + timeout;
    uint64_t next = c->pending ? c->sendAt : c->lastReply + HEARTBEAT;
    if (!c->pending && c->config.rate && c->nextTick < next)
      next = c->nextTick;
    int result = NetWait(&ready, 1, next < deadline ? next : deadline);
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
    Message m;
    if (received == NET_OK && NetSameAddress(&packet.peer, address) &&
        ProtocolDecode(&m, packet.data, packet.size)) {
      if (m.type == STOP_NOTICE && m.session && m.nonce == c->request.nonce &&
          (!c->request.epoch ||
           (m.epoch == c->request.epoch && m.session == c->request.session))) {
        if (!ConfirmStop(fd, address, &m, NULL, NULL) ||
            !PrintStop(&m.body.stop))
          return 1;
        return StopStatus(m.body.stop.reason, m.body.stop.signo);
      }
      if (m.type == KICK && m.epoch == c->request.epoch &&
          m.session == c->request.session) {
        return WriteText(STDOUT_FILENO, "Клиент отключён сервером\n") ? 0 : 1;
      }
      if (!NetNow(&now))
        break;
      int status = Reply(c, &m, stream, now);
      if (status)
        return status;
    }
  }
  if (interrupted)
    return 128 + (int)interrupted;
  perror("Работа UDP-клиента");
  return 1;
}

int main(int argc, char **argv) {
  struct sockaddr_in address;
  if (argc != 4 || !NetAddress(&address, argv[1], argv[2]) ||
      !ValidName(argv[3])) {
    fprintf(stderr, "Использование: crossroad_client SERVER_IP PORT STREAM\n");
    return 2;
  }
  Client client = {.request.type = HELLO, .pending = true};
  if (!NetSignals() || !NetNow(&client.lastReply)) {
    perror("Инициализация клиента");
    return 1;
  }
  client.request.nonce = (client.lastReply ^ ((uint64_t)getpid() << 32)) | 1;
  strcpy(client.request.body.stream, argv[3]);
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
  int status = Run(&client, fd, &address, argv[3]);
  if (close(fd) < 0 && !status)
    status = 1;
  if (fcntl(STDOUT_FILENO, F_SETFL, flags) < 0 && !status)
    status = 1;
  return status;
}
