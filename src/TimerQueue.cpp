#include "reactor/TimerQueue.h"

#include <sys/timerfd.h>
#include <unistd.h>

#include <cerrno>
#include <climits>
#include <cstring>
#include <stdexcept>
#include <string>

#include "reactor/Channel.h"
#include "reactor/EventLoop.h"
#include "reactor/Log.h"

namespace reactor {

TimerQueue::TimerQueue(EventLoop* loop)
    : loop_(loop),
      timerfd_(::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC)),
      channel_(),
      nextId_(0) {
  if (timerfd_ < 0) {
    throw std::runtime_error(std::string("timerfd_create failed: ") + std::strerror(errno));
  }
  channel_.reset(new Channel(loop_, timerfd_));
  channel_->setReadCallback([this](Timestamp) { handleRead(); });
  channel_->enableReading();
}

TimerQueue::~TimerQueue() {
  channel_->disableAll();
  channel_->remove();
  ::close(timerfd_);
}

TimerId TimerQueue::addTimer(TimerCallback cb, Timestamp when, int64_t intervalMicros) {
  loop_->assertInLoopThread();
  TimerPtr timer = std::make_shared<Timer>(std::move(cb), when, intervalMicros);
  timer->id = ++nextId_;
  timers_.insert(timer);
  timersById_[timer->id] = timer;
  resetTimerFd();
  return timer->id;
}

void TimerQueue::cancel(TimerId timerId) {
  loop_->assertInLoopThread();
  auto it = timersById_.find(timerId);
  if (it == timersById_.end()) {
    return;
  }
  timers_.erase(it->second);
  timersById_.erase(it);
  resetTimerFd();
}

int TimerQueue::pollTimeoutMs() const {
  if (timers_.empty()) {
    return -1;
  }
  const Timestamp now = Timestamp::now();
  const Timestamp earliest = timers_.begin()->get()->expiration;
  if (earliest <= now) {
    return 0;
  }
  const int64_t micros = timeDifference(earliest, now);
  int64_t ms = (micros + 999) / 1000;  // round up to avoid busy looping
  if (ms > INT_MAX) {
    ms = INT_MAX;
  }
  return static_cast<int>(ms);
}

void TimerQueue::handleRead() {
  // Drain the timerfd counter (ET mode may accumulate several expirations).
  uint64_t expirations = 0;
  while (::read(timerfd_, &expirations, sizeof expirations) ==
         static_cast<ssize_t>(sizeof expirations)) {
  }

  const Timestamp now = Timestamp::now();
  for (;;) {
    if (timers_.empty()) {
      break;
    }
    TimerPtr timer = *timers_.begin();
    if (now < timer->expiration) {
      break;
    }
    timers_.erase(timers_.begin());
    timersById_.erase(timer->id);

    if (timer->intervalMicros > 0) {
      // Re-arm before invoking the callback with the same id, so calling
      // cancel(id) from inside the callback stops the repeating timer.
      // The next expiration is based on `now`, avoiding a burst of catch-up
      // callbacks if the loop was stalled.
      timer->expiration = now + timer->intervalMicros;
      timers_.insert(timer);
      timersById_[timer->id] = timer;
    }
    if (timer->callback) {
      timer->callback();
    }
  }
  resetTimerFd();
}

void TimerQueue::resetTimerFd() {
  struct itimerspec its;
  std::memset(&its, 0, sizeof its);
  if (!timers_.empty()) {
    const Timestamp now = Timestamp::now();
    const Timestamp expiration = timers_.begin()->get()->expiration;
    if (expiration <= now) {
      its.it_value.tv_sec = 0;
      its.it_value.tv_nsec = 1;
    } else {
      const int64_t micros = timeDifference(expiration, now);
      its.it_value.tv_sec = micros / 1000000;
      its.it_value.tv_nsec = (micros % 1000000) * 1000;
    }
  }
  if (::timerfd_settime(timerfd_, 0, &its, nullptr) < 0) {
    LOG_ERROR << "timerfd_settime failed: " << std::strerror(errno);
  }
}

}  // namespace reactor
