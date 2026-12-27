#include "reactor/EpollPoller.h"

#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>

#include "reactor/Channel.h"
#include "reactor/EventLoop.h"
#include "reactor/Log.h"

namespace reactor {

namespace {

uint32_t toEpollEvents(uint32_t events, bool edgeTriggered) {
  uint32_t e = 0;
  if (edgeTriggered) {
    e = static_cast<uint32_t>(EPOLLET);
  }
  if (events & (POLLIN | POLLPRI)) {
    e |= EPOLLIN | EPOLLPRI;
  }
  if (events & POLLOUT) {
    e |= EPOLLOUT;
  }
  return e;
}

uint32_t fromEpollEvents(uint32_t events) {
  uint32_t e = 0;
  if (events & (EPOLLIN | EPOLLPRI)) {
    e |= POLLIN | POLLPRI;
  }
  if (events & EPOLLOUT) {
    e |= POLLOUT;
  }
  if (events & EPOLLERR) {
    e |= POLLERR;
  }
  if (events & EPOLLHUP) {
    e |= POLLHUP;
  }
  return e;
}

}  // namespace

EpollPoller::EpollPoller(EventLoop* loop, bool edgeTriggered)
    : Poller(loop),
      edgeTriggered_(edgeTriggered),
      epollfd_(::epoll_create1(EPOLL_CLOEXEC)),
      events_(kInitEventListSize) {
  if (epollfd_ < 0) {
    throw std::runtime_error(std::string("epoll_create1 failed: ") + std::strerror(errno));
  }
}

EpollPoller::~EpollPoller() {
  if (epollfd_ >= 0) {
    ::close(epollfd_);
  }
}

Timestamp EpollPoller::poll(int timeoutMs, ChannelList* activeChannels) {
  const int numEvents = ::epoll_wait(epollfd_, events_.data(),
                                     static_cast<int>(events_.size()), timeoutMs);
  const int savedErrno = errno;
  Timestamp now(Timestamp::now());
  if (numEvents > 0) {
    fillActiveChannels(numEvents, activeChannels);
    if (static_cast<size_t>(numEvents) == events_.size()) {
      events_.resize(events_.size() * 2);
    }
  } else if (numEvents < 0 && savedErrno != EINTR) {
    errno = savedErrno;
    LOG_ERROR << "epoll_wait failed: " << std::strerror(savedErrno);
  }
  return now;
}

void EpollPoller::updateChannel(Channel* channel) {
  const int index = channel->index();
  const int fd = channel->fd();
  if (index == kNew || index == kDeleted) {
    if (index == kNew) {
      if (channels_.find(fd) != channels_.end()) {
        LOG_ERROR << "EpollPoller::updateChannel fd=" << fd << " already registered";
        return;
      }
      channels_[fd] = channel;
    }
    channel->set_index(kAdded);
    update(EPOLL_CTL_ADD, channel);
  } else {
    auto it = channels_.find(fd);
    if (it == channels_.end()) {
      LOG_ERROR << "EpollPoller::updateChannel unregistered fd=" << fd;
      return;
    }
    if (channel->isNoneEvent()) {
      update(EPOLL_CTL_DEL, channel);
      channel->set_index(kDeleted);
    } else {
      update(EPOLL_CTL_MOD, channel);
    }
  }
}

void EpollPoller::removeChannel(Channel* channel) {
  const int fd = channel->fd();
  auto it = channels_.find(fd);
  if (it == channels_.end()) {
    channel->set_index(kNew);
    return;
  }
  if (channel->index() == kAdded) {
    update(EPOLL_CTL_DEL, channel);
  }
  channels_.erase(it);
  channel->set_index(kNew);
}

void EpollPoller::update(int operation, Channel* channel) {
  struct epoll_event event;
  std::memset(&event, 0, sizeof event);
  event.events = toEpollEvents(channel->events(), edgeTriggered_);
  event.data.fd = channel->fd();
  if (::epoll_ctl(epollfd_, operation, channel->fd(), &event) < 0) {
    LOG_ERROR << "epoll_ctl op=" << operation << " fd=" << channel->fd()
              << " failed: " << std::strerror(errno);
  }
}

void EpollPoller::fillActiveChannels(int numEvents, ChannelList* activeChannels) const {
  for (int i = 0; i < numEvents; ++i) {
    auto it = channels_.find(events_[i].data.fd);
    if (it == channels_.end()) {
      continue;
    }
    Channel* channel = it->second;
    channel->set_revents(fromEpollEvents(events_[i].events));
    activeChannels->push_back(channel);
  }
}

}  // namespace reactor
