#pragma once

#include <cstdint>
#include <memory>
#include <set>
#include <unordered_map>
#include <vector>

#include "reactor/Callbacks.h"
#include "reactor/Channel.h"
#include "reactor/Noncopyable.h"
#include "reactor/Timestamp.h"

namespace reactor {

using TimerId = uint64_t;

// Timer queue driven by timerfd + a binary min-heap (std::set ordered by
// (expiration, id)).
//
// - One timerfd per EventLoop keeps the timer logic inside the same epoll set,
//   so no extra thread or timeout calculation hack is needed.
// - addTimer() / cancel() must be called from the loop thread (EventLoop's
//   runAt/runAfter/runEvery/cancel enforce this).
class TimerQueue : Noncopyable {
 public:
  explicit TimerQueue(EventLoop* loop);
  ~TimerQueue();

  // Schedules cb at `when`; intervalMicros > 0 makes it a repeating timer.
  TimerId addTimer(TimerCallback cb, Timestamp when, int64_t intervalMicros);

  // Cancels a timer. Safe to call from inside the timer's own callback, which
  // stops a repeating timer.
  void cancel(TimerId timerId);

  // Milliseconds to pass to poll(): -1 if no timer, 0 if already expired.
  int pollTimeoutMs() const;

 private:
  struct Timer {
    Timer(TimerCallback cb, Timestamp when, int64_t interval)
        : id(0), expiration(when), intervalMicros(interval), callback(std::move(cb)) {}

    TimerId id;
    Timestamp expiration;
    int64_t intervalMicros;  // 0 => one-shot
    TimerCallback callback;
  };
  using TimerPtr = std::shared_ptr<Timer>;

  struct TimerCompare {
    bool operator()(const TimerPtr& lhs, const TimerPtr& rhs) const {
      if (lhs->expiration != rhs->expiration) return lhs->expiration < rhs->expiration;
      return lhs->id < rhs->id;
    }
  };

  void handleRead();
  void resetTimerFd();

  EventLoop* loop_;
  int timerfd_;
  std::unique_ptr<Channel> channel_;
  std::set<TimerPtr, TimerCompare> timers_;               // min-heap by expiration
  std::unordered_map<TimerId, TimerPtr> timersById_;      // O(1) cancel lookup
  TimerId nextId_;
};

}  // namespace reactor
