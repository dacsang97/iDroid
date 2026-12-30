// SPDX-License-Identifier: GPL-3.0-or-later

// A thread waits on a socket and another one closes that descriptor, or puts another file on
// its number with dup2: the wait ends, with EBADF for a read and ECONNABORTED for an accept.
// A duplicate of the socket goes on working. Go's runtime and libraries on it end their
// reader threads this way.
#include <errno.h>
#include <fcntl.h>
#include <mach/mach.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdatomic.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/uio.h>

#include "abi.h"

enum call { READ, READV, RECVFROM, RECVMSG, ACCEPT };
static const char* const kCall[] = {"read", "readv", "recvfrom", "recvmsg", "accept"};

struct waiter {
  int fd;
  enum call call;
  long r;
  int err;
  atomic_int done;
};

static void* wait_on(void* arg) {
  struct waiter* w = arg;
  char b[256];
  struct iovec v = {b, sizeof b};
  struct msghdr m = {.msg_iov = &v, .msg_iovlen = 1};
  errno = 0;
  switch (w->call) {
    case READ: w->r = read(w->fd, b, sizeof b); break;
    case READV: w->r = readv(w->fd, &v, 1); break;
    case RECVFROM: w->r = recvfrom(w->fd, b, sizeof b, 0, NULL, NULL); break;
    case RECVMSG: w->r = recvmsg(w->fd, &m, 0); break;
    case ACCEPT: w->r = accept(w->fd, NULL, NULL); break;
  }
  w->err = w->r < 0 ? errno : 0;
  atomic_store(&w->done, 1);
  return NULL;
}

// Until the thread sleeps: only its call on the socket does.
static void until_waiting(pthread_t t) {
  for (int seen = 0, i = 0; seen < 5 && i < 5000; ++i) {
    struct thread_basic_info info;
    mach_msg_type_number_t n = THREAD_BASIC_INFO_COUNT;
    if (thread_info(pthread_mach_thread_np(t), THREAD_BASIC_INFO, (thread_info_t)&info, &n)) return;
    seen = info.run_state == TH_STATE_WAITING ? seen + 1 : 0;
    usleep(1000);
  }
}

static int listener(int family) {
  int fd = socket(family, SOCK_STREAM, 0);
  struct sockaddr_in in = {.sin_len = sizeof in, .sin_family = AF_INET};
  in.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if (bind(fd, (struct sockaddr*)&in, sizeof in) || listen(fd, 1)) return -1;
  return fd;
}

static int connected(int* peer) {
  int l = listener(AF_INET), fd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in in;
  socklen_t n = sizeof in;
  if (getsockname(l, (struct sockaddr*)&in, &n) || connect(fd, (struct sockaddr*)&in, n)) return -1;
  *peer = accept(l, NULL, NULL);
  close(l);
  return fd;
}

enum kind { ROUTE, UNIX_STREAM, UNIX_DGRAM, UDP, TCP, LISTENER };
static const char* const kKind[] = {"route", "unix stream", "unix dgram", "udp", "tcp", "tcp listener"};

static int make(enum kind kind, int* peer) {
  int pair[2] = {-1, -1};
  *peer = -1;
  switch (kind) {
    case ROUTE: return socket(PF_ROUTE, SOCK_RAW, 0);
    case UNIX_STREAM: case UNIX_DGRAM:
      socketpair(AF_UNIX, kind == UNIX_STREAM ? SOCK_STREAM : SOCK_DGRAM, 0, pair);
      *peer = pair[1];
      return pair[0];
    case UDP: return socket(AF_INET, SOCK_DGRAM, 0);
    case TCP: return connected(peer);
    case LISTENER: return listener(AF_INET);
  }
  return -1;
}

static int woken(struct waiter* w) {
  for (int i = 0; i < 2000 && !atomic_load(&w->done); ++i) usleep(1000);
  return atomic_load(&w->done);
}

enum how { CLOSE, DUP2 };

static void ends(enum kind kind, enum call call, enum how how) {
  int peer;
  // Not on the stack: a thread that is never woken keeps it.
  static struct waiter all[32];
  static int used;
  struct waiter* w = &all[used++];
  w->fd = make(kind, &peer);
  w->call = call;
  pthread_t t;
  pthread_create(&t, NULL, wait_on, w);
  until_waiting(t);

  int r;
  if (how == CLOSE) {
    r = close(w->fd);
  } else {
    int null = open("/dev/null", O_RDWR);
    r = dup2(null, w->fd) == w->fd ? 0 : -1;
    close(null);
  }
  char key[96];
  snprintf(key, sizeof key, "%s, %s, %s", kKind[kind], kCall[call], how == CLOSE ? "close" : "dup2");
  if (woken(w)) {
    REC(key, "%d, then r=%ld errno=%d", r, w->r, w->err);
    pthread_join(t, NULL);
  } else {
    REC(key, "%d, then still waiting", r);
  }
  if (how == DUP2) close(w->fd);
  if (peer >= 0) close(peer);
}

// The socket itself is open as long as a duplicate is.
static void with_duplicate(void) {
  int peer;
  static struct waiter w;
  w.fd = make(UNIX_STREAM, &peer);
  w.call = READ;
  int copy = dup(w.fd);
  pthread_t t;
  pthread_create(&t, NULL, wait_on, &w);
  until_waiting(t);
  close(w.fd);
  if (woken(&w)) REC("a duplicate is open, read", "r=%ld errno=%d", w.r, w.err);
  else REC("a duplicate is open, read", "still waiting");
  char b[8] = {0};
  REC("then the peer writes", "%zd", write(peer, "after", 5));
  if (!atomic_load(&w.done)) return;  // the one still waiting took it
  long r = read(copy, b, sizeof b);
  REC("the duplicate reads", "%ld %s", r, b);
  close(copy);
  close(peer);
}

// Closed as the thread is on its way into the read, or in it: EBADF all the same.
static void often(void) {
  enum { TIMES = 300 };
  static struct waiter w;
  int ended = 0;
  for (int i = 0; i < TIMES; ++i) {
    memset(&w, 0, sizeof w);
    w.fd = socket(AF_INET, SOCK_DGRAM, 0);
    pthread_t t;
    pthread_create(&t, NULL, wait_on, &w);
    usleep(i % 50);
    close(w.fd);
    if (!woken(&w)) break;
    pthread_join(t, NULL);
    ended += w.r == -1 && w.err == EBADF;
  }
  REC("closed at any moment, reads that end with EBADF", "%d of %d", ended, TIMES);
}

int main(void) {
  for (enum kind k = ROUTE; k <= TCP; ++k) {
    ends(k, READ, CLOSE);
    ends(k, READ, DUP2);
  }
  for (enum call c = READV; c <= RECVMSG; ++c) ends(UDP, c, CLOSE);
  ends(LISTENER, ACCEPT, CLOSE);
  ends(LISTENER, ACCEPT, DUP2);
  with_duplicate();
  often();
  ABI_END();
  return 0;
}
