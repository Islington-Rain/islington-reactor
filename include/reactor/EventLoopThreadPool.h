#pragma once

#include <memory>
#include <string>
#include <vector>

#include "reactor/Callbacks.h"
#include "reactor/Noncopyable.h"

namespace reactor {

class EventLoop;
class EventLoopThread;

// A pool of EventLoopThreads used for the "one loop per thread + thread pool"
// architecture. getNextLoop() hands out loops in round-robin order.
class EventLoopThreadPool : Noncopyable {
 public:
  EventLoopThreadPool(EventLoop* baseLoop, std::string name);
  ~EventLoopThreadPool();

  void setThreadNum(int numThreads) { numThreads_ = numThreads; }

  // Starts all worker threads. Must be called in the base loop thread.
  void start(const ThreadInitCallback& cb = ThreadInitCallback());

  // Returns the next IO loop. If threadNum == 0, returns the base loop.
  EventLoop* getNextLoop();

  const std::vector<EventLoop*>& getAllLoops() const { return loops_; }
  bool started() const { return started_; }
  const std::string& name() const { return name_; }

 private:
  EventLoop* baseLoop_;
  std::string name_;
  bool started_;
  int numThreads_;
  size_t next_;
  std::vector<std::unique_ptr<EventLoopThread>> threads_;
  std::vector<EventLoop*> loops_;
};

}  // namespace reactor
