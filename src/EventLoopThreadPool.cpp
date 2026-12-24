#include "reactor/EventLoopThreadPool.h"

#include <cassert>
#include <utility>

#include "reactor/EventLoop.h"
#include "reactor/EventLoopThread.h"
#include "reactor/Log.h"

namespace reactor {

EventLoopThreadPool::EventLoopThreadPool(EventLoop* baseLoop, std::string name)
    : baseLoop_(baseLoop),
      name_(std::move(name)),
      started_(false),
      numThreads_(0),
      next_(0),
      threads_(),
      loops_() {}

EventLoopThreadPool::~EventLoopThreadPool() = default;

void EventLoopThreadPool::start(const ThreadInitCallback& cb) {
  assert(!started_);
  baseLoop_->assertInLoopThread();
  started_ = true;

  for (int i = 0; i < numThreads_; ++i) {
    threads_.push_back(std::make_unique<EventLoopThread>(cb, name_ + ":" + std::to_string(i)));
    loops_.push_back(threads_.back()->startLoop());
  }
  if (numThreads_ == 0 && cb) {
    cb(baseLoop_);
  }
  LOG_INFO << "EventLoopThreadPool [" << name_ << "] started with " << loops_.size()
           << " IO thread(s)";
}

EventLoop* EventLoopThreadPool::getNextLoop() {
  baseLoop_->assertInLoopThread();
  if (loops_.empty()) {
    return baseLoop_;
  }
  EventLoop* loop = loops_[next_];
  next_ = (next_ + 1) % loops_.size();
  return loop;
}

}  // namespace reactor
