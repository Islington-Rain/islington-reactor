#pragma once

#include <sys/epoll.h>

#include <vector>

#include "reactor/Poller.h"

namespace reactor {

// epoll(7) backend.
//
// Supports two trigger modes:
//   - Level-Triggered (default): epoll_wait reports an fd as long as it is ready.
//   - Edge-Triggered (REACTOR_EPOLL_MODE=et): reported only on state transitions.
//     ET requires every registered fd to be non-blocking and every read/write
//     handler to loop until EAGAIN; the library guarantees both.
class EpollPoller : public Poller {
 public:
  explicit EpollPoller(EventLoop* loop, bool edgeTriggered = false);
  ~EpollPoller() override;

  Timestamp poll(int timeoutMs, ChannelList* activeChannels) override;
  void updateChannel(Channel* channel) override;
  void removeChannel(Channel* channel) override;

  const char* backendName() const override { return edgeTriggered_ ? "epoll(ET)" : "epoll(LT)"; }
  bool edgeTriggered() const override { return edgeTriggered_; }

 private:
  // Channel::index() states for this backend.
  static const int kNew = -1;      // not registered in epoll yet
  static const int kAdded = 1;     // registered in epoll
  static const int kDeleted = 2;   // removed from epoll, kept in channels_

  static const int kInitEventListSize = 64;

  void fillActiveChannels(int numEvents, ChannelList* activeChannels) const;
  void update(int operation, Channel* channel);

  const bool edgeTriggered_;
  int epollfd_;
  std::vector<struct epoll_event> events_;
};

}  // namespace reactor
