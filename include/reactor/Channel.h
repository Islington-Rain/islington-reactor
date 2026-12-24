#pragma once

#include <cstdint>
#include <functional>
#include <memory>

#include "reactor/Noncopyable.h"
#include "reactor/Poller.h"
#include "reactor/Timestamp.h"

namespace reactor {

class EventLoop;

// A selectable I/O event dispatcher bound to one fd and one EventLoop.
//
// The owner (TcpConnection / Acceptor / TimerQueue) installs callbacks;
// EventLoop polls the fd via Poller and calls handleEvent() when it is ready.
class Channel : Noncopyable {
 public:
  using EventCallback = std::function<void()>;
  using ReadEventCallback = std::function<void(Timestamp)>;

  Channel(EventLoop* loop, int fd);
  ~Channel();

  // Dispatches according to revents_ and the installed callbacks.
  void handleEvent(Timestamp receiveTime);

  void setReadCallback(ReadEventCallback cb) { readCallback_ = std::move(cb); }
  void setWriteCallback(EventCallback cb) { writeCallback_ = std::move(cb); }
  void setCloseCallback(EventCallback cb) { closeCallback_ = std::move(cb); }
  void setErrorCallback(EventCallback cb) { errorCallback_ = std::move(cb); }

  // Binds this channel to an owner object managed by shared_ptr. While handling
  // an event the channel keeps the owner alive, so callbacks may safely drop the
  // owner's last external reference (e.g. removing a TcpConnection).
  void tie(const std::shared_ptr<void>& owner);

  int fd() const { return fd_; }
  uint32_t events() const { return events_; }
  void set_revents(uint32_t revents) { revents_ = revents; }

  bool isNoneEvent() const { return events_ == Poller::kNoneEvent; }
  bool isWriting() const { return (events_ & Poller::kWriteEvent) != 0; }
  bool isReading() const { return (events_ & Poller::kReadEvent) != 0; }

  // Read / write / delete index owned by the active Poller backend.
  int index() const { return index_; }
  void set_index(int index) { index_ = index; }

  EventLoop* ownerLoop() const { return loop_; }

  void enableReading();
  void disableReading();
  void enableWriting();
  void disableWriting();
  void disableAll();

  // Removes this channel from the poller. events() must be zero beforehand.
  void remove();

 private:
  void update();
  void handleEventWithGuard(Timestamp receiveTime);

  EventLoop* loop_;
  const int fd_;
  uint32_t events_;
  uint32_t revents_;
  int index_;

  std::weak_ptr<void> tie_;
  bool tied_;
  bool eventHandling_;
  bool addedToLoop_;

  ReadEventCallback readCallback_;
  EventCallback writeCallback_;
  EventCallback closeCallback_;
  EventCallback errorCallback_;
};

}  // namespace reactor
