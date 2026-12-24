#include "reactor/EventLoopThread.h"

#include <cassert>
#include <utility>

#include "reactor/EventLoop.h"

namespace reactor {

EventLoopThread::EventLoopThread(ThreadInitCallback cb, std::string name)
    : loop_(nullptr),
      exiting_(false),
      thread_(),
      mutex_(),
      cond_(),
      callback_(std::move(cb)),
      name_(std::move(name)) {}

EventLoopThread::~EventLoopThread() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    exiting_ = true;
    if (loop_ != nullptr) {
      loop_->quit();
    }
  }
  if (thread_.joinable()) {
    thread_.join();
  }
}

EventLoop* EventLoopThread::startLoop() {
  assert(!thread_.joinable());
  thread_ = std::thread(&EventLoopThread::threadFunc, this);

  EventLoop* loop = nullptr;
  {
    std::unique_lock<std::mutex> lock(mutex_);
    cond_.wait(lock, [this] { return loop_ != nullptr; });
    loop = loop_;
  }
  return loop;
}

void EventLoopThread::threadFunc() {
  EventLoop loop;
  if (callback_) {
    callback_(&loop);
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    loop_ = &loop;
    if (exiting_) {
      loop.quit();
    }
  }
  cond_.notify_one();

  loop.loop();

  std::lock_guard<std::mutex> lock(mutex_);
  loop_ = nullptr;
}

}  // namespace reactor
