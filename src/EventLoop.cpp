#include "reactor/EventLoop.h"

#include <sys/eventfd.h>
#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>

#include "reactor/Channel.h"
#include "reactor/CurrentThread.h"
#include "reactor/Log.h"
#include "reactor/Poller.h"

namespace reactor {

namespace {

thread_local EventLoop* t_loopInThisThread = nullptr;

const int kPollTimeMs = 10000;  // fallback cap; timers usually shorten it

}  // namespace

EventLoop::EventLoop()
    : looping_(false),
      quit_(false),
      callingPendingFunctors_(false),
      threadId_(static_cast<long>(CurrentThread::tid())),
      poller_(Poller::newDefaultPoller(this)),
      timerQueue_(),
      wakeupFd_(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)),
      wakeupChannel_(),
      pollReturnTime_(),
      mutex_(),
      pendingFunctors_() {
  if (wakeupFd_ < 0) {
    throw std::runtime_error(std::string("eventfd failed: ") + std::strerror(errno));
  }
  if (t_loopInThisThread != nullptr) {
    ::close(wakeupFd_);
    throw std::runtime_error("Another EventLoop already exists in this thread");
  }
  t_loopInThisThread = this;

  LOG_DEBUG << "EventLoop created " << this << " in thread " << threadId_
            << " backend=" << poller_->backendName();

  timerQueue_.reset(new TimerQueue(this));
  wakeupChannel_.reset(new Channel(this, wakeupFd_));
  wakeupChannel_->setReadCallback([this](Timestamp) { handleWakeupRead(); });
  wakeupChannel_->enableReading();
}

EventLoop::~EventLoop() {
  assert(!looping_);
  LOG_DEBUG << "EventLoop destroyed " << this << " in thread " << threadId_;
  wakeupChannel_->disableAll();
  wakeupChannel_->remove();
  wakeupChannel_.reset();
  timerQueue_.reset();
  ::close(wakeupFd_);
  t_loopInThisThread = nullptr;
}

void EventLoop::loop() {
  assert(!looping_);
  assertInLoopThread();
  looping_ = true;
  LOG_INFO << "EventLoop " << this << " start looping (poller=" << poller_->backendName() << ")";

  while (!quit_.load(std::memory_order_acquire)) {
    activeChannels_.clear();
    int timeoutMs = timerQueue_->pollTimeoutMs();
    if (timeoutMs < 0) {
      timeoutMs = kPollTimeMs;
    }
    pollReturnTime_ = poller_->poll(timeoutMs, &activeChannels_);
    for (Channel* channel : activeChannels_) {
      channel->handleEvent(pollReturnTime_);
    }
    doPendingFunctors();
  }

  // Flush cleanup tasks that were queued before quit() (for example
  // TcpConnection::connectDestroyed posted by TcpServer's destructor).
  while (hasPendingFunctors()) {
    doPendingFunctors();
  }

  looping_ = false;
  LOG_INFO << "EventLoop " << this << " stop looping";
}

void EventLoop::quit() {
  quit_.store(true, std::memory_order_release);
  if (!isInLoopThread()) {
    wakeup();
  }
}

void EventLoop::runInLoop(Functor cb) {
  if (isInLoopThread()) {
    cb();
  } else {
    queueInLoop(std::move(cb));
  }
}

void EventLoop::queueInLoop(Functor cb) {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    pendingFunctors_.push_back(std::move(cb));
  }
  if (!isInLoopThread() || callingPendingFunctors_) {
    wakeup();
  }
}

TimerId EventLoop::runAt(Timestamp time, TimerCallback cb) {
  assertInLoopThread();
  return timerQueue_->addTimer(std::move(cb), time, 0);
}

TimerId EventLoop::runAfter(double delaySeconds, TimerCallback cb) {
  assertInLoopThread();
  const int64_t micros = static_cast<int64_t>(delaySeconds * 1000000.0);
  return timerQueue_->addTimer(std::move(cb), Timestamp::now() + micros, 0);
}

TimerId EventLoop::runEvery(double intervalSeconds, TimerCallback cb) {
  assertInLoopThread();
  const int64_t micros = static_cast<int64_t>(intervalSeconds * 1000000.0);
  if (micros <= 0) {
    throw std::invalid_argument("EventLoop::runEvery interval must be positive");
  }
  return timerQueue_->addTimer(std::move(cb), Timestamp::now() + micros, micros);
}

void EventLoop::cancel(TimerId timerId) {
  assertInLoopThread();
  timerQueue_->cancel(timerId);
}

void EventLoop::updateChannel(Channel* channel) {
  poller_->updateChannel(channel);
}

void EventLoop::removeChannel(Channel* channel) {
  poller_->removeChannel(channel);
}

bool EventLoop::hasChannel(Channel* channel) const {
  return poller_->hasChannel(channel);
}

void EventLoop::wakeup() {
  const uint64_t one = 1;
  const ssize_t n = ::write(wakeupFd_, &one, sizeof one);
  (void)n;
}

void EventLoop::handleWakeupRead() {
  uint64_t value = 0;
  while (::read(wakeupFd_, &value, sizeof value) == static_cast<ssize_t>(sizeof value)) {
  }
}

void EventLoop::doPendingFunctors() {
  std::vector<Functor> functors;
  callingPendingFunctors_ = true;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    functors.swap(pendingFunctors_);
  }
  for (const Functor& functor : functors) {
    if (functor) {
      functor();
    }
  }
  callingPendingFunctors_ = false;
}

bool EventLoop::hasPendingFunctors() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return !pendingFunctors_.empty();
}

bool EventLoop::isInLoopThread() const {
  return threadId_ == static_cast<long>(CurrentThread::tid());
}

void EventLoop::assertInLoopThread() const {
  if (!isInLoopThread()) {
    LOG_FATAL << "EventLoop::assertInLoopThread - EventLoop " << this
              << " was created in thread " << threadId_ << ", current thread is "
              << CurrentThread::tid();
  }
}

EventLoop* EventLoop::getEventLoopOfCurrentThread() {
  return t_loopInThisThread;
}

}  // namespace reactor
