#pragma once

#include <sys/syscall.h>
#include <sys/types.h>
#include <unistd.h>

namespace reactor {
namespace CurrentThread {

// Cached kernel thread id (gettid) of the calling thread.
inline pid_t tid() {
  static thread_local pid_t cachedTid = 0;
  if (cachedTid == 0) {
    cachedTid = static_cast<pid_t>(::syscall(SYS_gettid));
  }
  return cachedTid;
}

}  // namespace CurrentThread
}  // namespace reactor
