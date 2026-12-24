#include "reactor/Channel.h"

#include <cassert>

#include "reactor/EventLoop.h"
#include "reactor/Log.h"

namespace reactor {

Channel::Channel(EventLoop* loop, int fd)
    : loop_(loop),
      fd_(fd),
      events_(0),
      revents_(0),
      index_(-1),
      tied_(false),
      eventHandling_(false),
      addedToLoop_(false) {}

Channel::~Channel() {
  assert(!eventHandling_);
  assert(!addedToLoop_);
}

void Channel::tie(const std::shared_ptr<void>& owner) {
  tie_ = owner;
  tied_ = true;
}

void Channel::update() {
  addedToLoop_ = true;
  loop_->updateChannel(this);
}

void Channel::remove() {
  assert(isNoneEvent());
  addedToLoop_ = false;
  loop_->removeChannel(this);
}

void Channel::enableReading() {
  events_ |= Poller::kReadEvent;
  update();
}

void Channel::disableReading() {
  events_ &= ~Poller::kReadEvent;
  update();
}

void Channel::enableWriting() {
  events_ |= Poller::kWriteEvent;
  update();
}

void Channel::disableWriting() {
  events_ &= ~Poller::kWriteEvent;
  update();
}

void Channel::disableAll() {
  if (events_ == Poller::kNoneEvent) {
    return;
  }
  events_ = Poller::kNoneEvent;
  update();
}

void Channel::handleEvent(Timestamp receiveTime) {
  if (tied_) {
    std::shared_ptr<void> guard = tie_.lock();
    if (guard) {
      handleEventWithGuard(receiveTime);
    }
  } else {
    handleEventWithGuard(receiveTime);
  }
}

void Channel::handleEventWithGuard(Timestamp receiveTime) {
  eventHandling_ = true;
  LOG_TRACE << "Channel::handleEvent fd=" << fd_ << " revents=" << revents_;

  if ((revents_ & POLLHUP) && !(revents_ & POLLIN)) {
    if (closeCallback_) {
      closeCallback_();
    }
  }
  if (revents_ & POLLNVAL) {
    LOG_WARN << "Channel::handleEvent fd=" << fd_ << " POLLNVAL";
  }
  if (revents_ & (POLLIN | POLLPRI)) {
    if (readCallback_) {
      readCallback_(receiveTime);
    }
  }
  if (revents_ & POLLOUT) {
    if (writeCallback_) {
      writeCallback_();
    }
  }
  if (revents_ & (POLLERR | POLLHUP | POLLNVAL)) {
    if (errorCallback_) {
      errorCallback_();
    }
  }
  eventHandling_ = false;
}

}  // namespace reactor
