#pragma once

#include <poll.h>

#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "reactor/Noncopyable.h"
#include "reactor/Timestamp.h"

namespace reactor {

class Channel;
class EventLoop;

// Abstract I/O multiplexing backend.
//
// The library ships two backends:
//   - EpollPoller : epoll(7) based, O(1) readiness delivery, optional ET mode.
//   - PollPoller  : poll(2) based, portable fallback, no fd limit.
//
// Select as backend with the REACTOR_POLLER environment variable
// ("poll" selects PollPoller, anything else selects epoll).
// With epoll, REACTOR_EPOLL_MODE=et enables edge-triggered mode.
class Poller : Noncopyable {
 public:
  using ChannelList = std::vector<Channel*>;

  static constexpr uint32_t kNoneEvent = 0;
  static constexpr uint32_t kReadEvent = POLLIN | POLLPRI;
  static constexpr uint32_t kWriteEvent = POLLOUT;

  explicit Poller(EventLoop* loop);
  virtual ~Poller();

  // Waits for ready events, fills activeChannels, returns the poll timestamp.
  virtual Timestamp poll(int timeoutMs, ChannelList* activeChannels) = 0;

  // Adds / modifies / removes the channel's fd according to its events().
  virtual void updateChannel(Channel* channel) = 0;
  virtual void removeChannel(Channel* channel) = 0;

  virtual const char* backendName() const = 0;
  virtual bool edgeTriggered() const { return false; }

  bool hasChannel(Channel* channel) const;

  static Poller* newDefaultPoller(EventLoop* loop);

 protected:
  using ChannelMap = std::unordered_map<int, Channel*>;
  ChannelMap channels_;
};

}  // namespace reactor
