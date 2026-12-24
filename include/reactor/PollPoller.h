#pragma once

#include <poll.h>

#include <vector>

#include "reactor/Poller.h"

namespace reactor {

// poll(2) backend: no fd limit, but O(n) scan and full array copy per call.
// Useful as a portable fallback when epoll is unavailable.
class PollPoller : public Poller {
 public:
  explicit PollPoller(EventLoop* loop);
  ~PollPoller() override;

  Timestamp poll(int timeoutMs, ChannelList* activeChannels) override;
  void updateChannel(Channel* channel) override;
  void removeChannel(Channel* channel) override;

  const char* backendName() const override { return "poll(LT)"; }

 private:
  // Channel::index() is the position inside pollfds_ (or -1 when not added).
  std::vector<struct pollfd> pollfds_;
};

}  // namespace reactor
