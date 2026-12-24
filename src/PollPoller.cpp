#include "reactor/PollPoller.h"

#include <cassert>
#include <cerrno>
#include <cstring>

#include "reactor/Channel.h"
#include "reactor/EventLoop.h"
#include "reactor/Log.h"

namespace reactor {

PollPoller::PollPoller(EventLoop* loop) : Poller(loop) {}

PollPoller::~PollPoller() = default;

Timestamp PollPoller::poll(int timeoutMs, ChannelList* activeChannels) {
  const int numEvents = ::poll(pollfds_.data(), pollfds_.size(), timeoutMs);
  const int savedErrno = errno;
  Timestamp now(Timestamp::now());
  if (numEvents > 0) {
    for (struct pollfd& pfd : pollfds_) {
      if (pfd.revents > 0) {
        auto it = channels_.find(pfd.fd);
        if (it != channels_.end()) {
          Channel* channel = it->second;
          channel->set_revents(static_cast<uint32_t>(pfd.revents));
          activeChannels->push_back(channel);
        }
        pfd.revents = 0;
      }
    }
  } else if (numEvents < 0 && savedErrno != EINTR) {
    errno = savedErrno;
    LOG_ERROR << "poll failed: " << std::strerror(savedErrno);
  }
  return now;
}

void PollPoller::updateChannel(Channel* channel) {
  if (channel->index() < 0) {
    // New channel: append to pollfds_ and record its position in index().
    struct pollfd pfd;
    pfd.fd = channel->fd();
    pfd.events = static_cast<short>(channel->events());
    pfd.revents = 0;
    channel->set_index(static_cast<int>(pollfds_.size()));
    pollfds_.push_back(pfd);
    channels_[pfd.fd] = channel;
  } else {
    auto it = channels_.find(channel->fd());
    if (it == channels_.end()) {
      LOG_ERROR << "PollPoller::updateChannel unregistered fd=" << channel->fd();
      return;
    }
    struct pollfd& pfd = pollfds_[channel->index()];
    pfd.fd = channel->fd();
    pfd.events = static_cast<short>(channel->events());
    pfd.revents = 0;
  }
}

void PollPoller::removeChannel(Channel* channel) {
  auto it = channels_.find(channel->fd());
  if (it == channels_.end()) {
    channel->set_index(-1);
    return;
  }
  const int idx = channel->index();
  assert(idx >= 0 && idx < static_cast<int>(pollfds_.size()));
  if (idx == static_cast<int>(pollfds_.size()) - 1) {
    pollfds_.pop_back();
  } else {
    // Swap with the last entry to keep removal O(1), and fix the moved channel's index.
    const int movedFd = pollfds_.back().fd;
    std::swap(pollfds_[idx], pollfds_.back());
    pollfds_.pop_back();
    auto moved = channels_.find(movedFd);
    if (moved != channels_.end()) {
      moved->second->set_index(idx);
    }
  }
  channels_.erase(it);
  channel->set_index(-1);
}

}  // namespace reactor
