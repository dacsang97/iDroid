// SPDX-License-Identifier: GPL-3.0-or-later

// Descriptor numbers that a call of this process is using, for a close or dup2 onto them.
#pragma once
#include <sys/types.h>
#include <cerrno>
#include <cstdint>

#include "pthread_cancel.h"
#include "shm.h"

namespace idroid::trap {

// A descriptor number that a call uses over more than one step (sendfile), or waits on. A close
// or dup2 onto it marks the watch.
struct FdWatch {
  int fd;
  bool replaced = false;
  FdWatch* next = nullptr;
  int32_t waiter = 0;  // the thread to interrupt (WaitingCall)
  bool ended = false;  // interrupted for a close or dup2
};
// bsd.cpp (absent in host tests that link bsd_net.cpp alone).
void watch_fd(FdWatch& w) __attribute__((weak));
void unwatch_fd(FdWatch& w) __attribute__((weak));

// Around a host call that may wait on a guest's socket. Linux leaves a thread waiting on a
// socket whose descriptor another thread closes; XNU ends the wait. So the close interrupts
// the thread until it is out of the call, and closes then (bsd.cpp EndedCalls).
class WaitingCall {
 public:
  explicit WaitingCall(int fd) : w_{fd} {
    if (fd < 0 || !watch_fd) return;
    w_.waiter = shm::tid();
    watch_fd(w_);
    in_ = true;
  }
  ~WaitingCall() { leave(); }
  // Takes the call's result and errno: errno is `gone` where a close ended the wait.
  ssize_t end(ssize_t r, int gone = EBADF) {
    const int error = errno;
    leave();
    errno = r < 0 && error == EINTR && w_.ended ? gone : error;
    return r;
  }
  WaitingCall(const WaitingCall&) = delete;
  WaitingCall& operator=(const WaitingCall&) = delete;

 private:
  void leave() {
    if (!in_) return;
    in_ = false;
    unwatch_fd(w_);
    // None is sent from here on; one that came too late is not to interrupt the next call.
    if (w_.ended && pthread_cancel::g_drain_cancel_signal) pthread_cancel::g_drain_cancel_signal();
  }
  FdWatch w_;
  bool in_ = false;
};

}  // namespace idroid::trap
