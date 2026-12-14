#include "net.h"
#include "crossroad.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

volatile sig_atomic_t interrupted;

static void Signal(int number) {
  if (!interrupted)
    interrupted = number;
}

bool NetSignals(void) {
  struct sigaction action = {.sa_handler = Signal};
  if (sigemptyset(&action.sa_mask) < 0 ||
      sigaddset(&action.sa_mask, SIGINT) < 0 ||
      sigaddset(&action.sa_mask, SIGTERM) < 0 ||
      sigaction(SIGINT, &action, NULL) < 0 ||
      sigaction(SIGTERM, &action, NULL) < 0)
    return false;
  action.sa_handler = SIG_IGN;
  return sigaction(SIGPIPE, &action, NULL) == 0;
}

int NetConsole(int *flags, uint64_t *now, uint64_t *nonce) {
  if (!NetSignals() || !NetNow(now))
    return -1;
  int fd = NetOpen(NULL);
  if (fd < 0)
    return -1;
  *flags = OutputNonblocking();
  if (*flags < 0) {
    int error = errno;
    (void)close(fd);
    errno = error;
    return -1;
  }
  *nonce = (*now ^ ((uint64_t)getpid() << 32)) | 1;
  return fd;
}

int NetConsoleClose(int fd, int flags, int status) {
  bool closed = close(fd) == 0, restored = OutputRestore(flags);
  return (closed && restored) || status ? status : 1;
}

bool NetAddress(struct sockaddr_in *address, const char *ip, const char *port) {
  uint64_t number;
  struct sockaddr_in a = {.sin_family = AF_INET};
  if (!Number(port, UINT16_MAX, &number) || !number ||
      inet_pton(AF_INET, ip, &a.sin_addr) != 1) {
    errno = EINVAL;
    return false;
  }
  a.sin_port = htons((uint16_t)number);
  *address = a;
  return true;
}

bool NetSameAddress(const struct sockaddr_in *a, const struct sockaddr_in *b) {
  return a->sin_family == AF_INET && b->sin_family == AF_INET &&
         a->sin_port == b->sin_port && a->sin_addr.s_addr == b->sin_addr.s_addr;
}

int NetOpen(const struct sockaddr_in *local) {
  int fd = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
  if (fd < 0)
    return -1;
  int flags = fcntl(fd, F_GETFL);
  if (flags >= 0 && fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0 &&
      fcntl(fd, F_SETFD, FD_CLOEXEC) == 0 &&
      (!local || bind(fd, (const struct sockaddr *)local, sizeof(*local)) == 0))
    return fd;
  int error = errno;
  (void)close(fd);
  errno = error;
  return -1;
}

static NetResult IoError(void) {
  return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR ? NET_AGAIN
                                                                   : NET_ERROR;
}

NetResult NetSend(int fd, const struct sockaddr_in *peer, const char *data,
                  size_t size) {
  if (!size || size > NET_DATAGRAM_SIZE) {
    errno = EMSGSIZE;
    return NET_ERROR;
  }
  ssize_t n =
      sendto(fd, data, size, 0, (const struct sockaddr *)peer, sizeof(*peer));
  if (n < 0)
    return IoError();
  if ((size_t)n == size)
    return NET_OK;
  errno = EIO;
  return NET_ERROR;
}

NetResult NetReceive(int fd, Datagram *packet) {
  struct iovec buffer = {.iov_base = packet->data,
                         .iov_len = sizeof(packet->data)};
  struct msghdr message = {.msg_name = &packet->peer,
                           .msg_namelen = sizeof(packet->peer),
                           .msg_iov = &buffer,
                           .msg_iovlen = 1};
  packet->size = 0;
  ssize_t n = recvmsg(fd, &message, 0);
  if (n < 0)
    return IoError();
  if (!n || (message.msg_flags & MSG_TRUNC) ||
      (size_t)n > sizeof(packet->data) ||
      message.msg_namelen < sizeof(packet->peer) ||
      packet->peer.sin_family != AF_INET)
    return NET_DROPPED;
  packet->size = (size_t)n;
  return NET_OK;
}

bool NetNow(uint64_t *now) {
  struct timespec time;
  if (clock_gettime(CLOCK_MONOTONIC, &time) < 0)
    return false;
  uint64_t seconds = (uint64_t)time.tv_sec, nanos = (uint64_t)time.tv_nsec;
  if (seconds > (UINT64_MAX - nanos) / UINT64_C(1000000000)) {
    errno = EOVERFLOW;
    return false;
  }
  *now = seconds * UINT64_C(1000000000) + nanos;
  return true;
}

int NetWait(struct pollfd *fds, nfds_t count, uint64_t deadline,
            bool interruptible) {
  for (;;) {
    if (interruptible && interrupted) {
      errno = EINTR;
      return -1;
    }
    uint64_t now;
    if (!NetNow(&now))
      return -1;
    uint64_t left = deadline > now ? deadline - now : 0;
    uint64_t ms = left / NS + (left % NS != 0);
    // Сигнал между проверкой флага и poll не должен оставить процесс ждать
    // окончания длинного модельного такта или регистрации.
    int result = poll(fds, count, ms > 100 ? 100 : (int)ms);
    if (result != 0 || !left)
      return result;
  }
}

NetResult NetReadPeer(int fd, const struct sockaddr_in *peer, Datagram *packet,
                      uint64_t deadline) {
  struct pollfd ready = {.fd = fd, .events = POLLIN};
  int result = NetWait(&ready, 1, deadline, true);
  if (result < 0)
    return errno == EINTR ? NET_AGAIN : NET_ERROR;
  if (!result)
    return NET_AGAIN;
  if (!(ready.revents & POLLIN)) {
    errno = EIO;
    return NET_ERROR;
  }
  NetResult received = NetReceive(fd, packet);
  return received == NET_OK && !NetSameAddress(&packet->peer, peer)
             ? NET_DROPPED
             : received;
}
