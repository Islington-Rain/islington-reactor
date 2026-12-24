#pragma once

#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "reactor/Callbacks.h"
#include "reactor/Noncopyable.h"

namespace reactor {

class EventLoop;

// Owns a thread that runs an EventLoop. The loop object lives on the thread's
// stack and is destroyed when the thread exits.
class EventLoopThread : Noncopyable {
 public:
  explicit EventLoopThread(ThreadInitCallback cb = ThreadInitCallback(),
                           std::string name = std::string());
  ~EventLoopThread();

  // Blocks until the loop is created and returns its pointer.
  EventLoop* startLoop();

 private:
  void threadFunc();

  EventLoop* loop_;
  bool exiting_;
  std::thread thread_;
  std::mutex mutex_;
  std::condition_variable cond_;
  ThreadInitCallback callback_;
  std::string name_;
};

}  // namespace reactor
