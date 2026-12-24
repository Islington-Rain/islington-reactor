#include "reactor/Poller.h"

#include <cstdlib>
#include <cstring>

#include "reactor/Channel.h"
#include "reactor/EpollPoller.h"
#include "reactor/EventLoop.h"
#include "reactor/PollPoller.h"

namespace reactor {

Poller::Poller(EventLoop* /*loop*/) {}

Poller::~Poller() = default;

bool Poller::hasChannel(Channel* channel) const {
  auto it = channels_.find(channel->fd());
  return it != channels_.end() && it->second == channel;
}

Poller* Poller::newDefaultPoller(EventLoop* loop) {
  const char* backend = std::getenv("REACTOR_POLLER");
  if (backend != nullptr && std::strcmp(backend, "poll") == 0) {
    return new PollPoller(loop);
  }
  const char* mode = std::getenv("REACTOR_EPOLL_MODE");
  const bool edgeTriggered = (mode != nullptr && std::strcmp(mode, "et") == 0);
  return new EpollPoller(loop, edgeTriggered);
}

}  // namespace reactor
