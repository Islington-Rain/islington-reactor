#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <vector>

#include "reactor/Callbacks.h"
#include "reactor/Noncopyable.h"
#include "reactor/TimerQueue.h"
#include "reactor/Timestamp.h"

namespace reactor {

class Channel;
class Poller;

// One event loop per thread ("one loop per thread").
//
// Responsibilities:
//   - Drive the Poller and dispatch ready events to Channels.
//   - Own the TimerQueue (timerfd) and a wakeup eventfd.
//   - Execute cross-thread tasks queued through runInLoop()/queueInLoop().
class EventLoop : Noncopyable {
 public:
  using Functor = std::function<void()>;

  EventLoop();
  ~EventLoop();

  // Runs the loop until quit() is called. Must be called in the owning thread.
  void loop();

  // Thread-safe. Makes loop() return after the current iteration.
  void quit();

  // Runs cb in the loop thread: immediately if already there, otherwise queued.
  void runInLoop(Functor cb);
  // Always queues cb and wakes up the loop if needed. Thread-safe.
  void queueInLoop(Functor cb);

  // Timers. Must be called from the loop thread.
  TimerId runAt(Timestamp time, TimerCallback cb);
  TimerId runAfter(double delaySeconds, TimerCallback cb);
  TimerId runEvery(double intervalSeconds, TimerCallback cb);
  void cancel(TimerId timerId);

  // Internal use by Channel / Poller.
  void updateChannel(Channel* channel);
  void removeChannel(Channel* channel);
  bool hasChannel(Channel* channel) const;

  void wakeup();

  bool isInLoopThread() const;
  void assertInLoopThread() const;

  static EventLoop* getEventLoopOfCurrentThread();

 private:
  void handleWakeupRead();
  void doPendingFunctors();
  bool hasPendingFunctors() const;

  bool looping_;
  std::atomic<bool> quit_;
  bool callingPendingFunctors_;
  const long threadId_;

  std::unique_ptr<Poller> poller_;
  std::unique_ptr<TimerQueue> timerQueue_;
  int wakeupFd_;
  std::unique_ptr<Channel> wakeupChannel_;

  std::vector<Channel*> activeChannels_;
  Timestamp pollReturnTime_;

  mutable std::mutex mutex_;
  std::vector<Functor> pendingFunctors_;
};

}  // namespace reactor
