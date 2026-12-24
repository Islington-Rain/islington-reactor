#include "reactor/Acceptor.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>

#include "reactor/EventLoop.h"
#include "reactor/Log.h"

namespace reactor {

Acceptor::Acceptor(EventLoop* loop, const InetAddress& listenAddr, bool reusePort)
    : loop_(loop),
      acceptSocket_(Socket::createNonblockingOrDie(listenAddr.family())),
      acceptChannel_(loop, acceptSocket_.fd()),
      newConnectionCallback_(),
      listening_(false),
      idleFd_(::open("/dev/null", O_RDONLY | O_CLOEXEC)) {
  if (idleFd_ < 0) {
    throw std::runtime_error(std::string("Acceptor: open /dev/null failed: ") +
                             std::strerror(errno));
  }
  acceptSocket_.setReuseAddr(true);
  acceptSocket_.setReusePort(reusePort);
  acceptSocket_.bindAddress(listenAddr);
  acceptChannel_.setReadCallback([this](Timestamp) { handleRead(); });
}

Acceptor::~Acceptor() {
  acceptChannel_.disableAll();
  acceptChannel_.remove();
  if (idleFd_ >= 0) {
    ::close(idleFd_);
  }
}

void Acceptor::listen() {
  loop_->assertInLoopThread();
  listening_ = true;
  acceptSocket_.listen();
  acceptChannel_.enableReading();
}

void Acceptor::handleRead() {
  loop_->assertInLoopThread();
  InetAddress peerAddr;
  // Loop until EAGAIN: works for both LT and ET epoll modes. Every accepted fd
  // is non-blocking (accept4 with SOCK_NONBLOCK).
  for (;;) {
    const int connfd = acceptSocket_.accept(&peerAddr);
    if (connfd >= 0) {
      if (newConnectionCallback_) {
        newConnectionCallback_(connfd, peerAddr);
      } else {
        ::close(connfd);
      }
      continue;
    }
    const int err = errno;
    if (err == EAGAIN || err == EWOULDBLOCK) {
      break;
    }
    if (err == EINTR || err == ECONNABORTED) {
      continue;
    }
    if (err == EMFILE || err == ENFILE) {
      // Out of descriptors. Release the reserved idle fd, accept and close the
      // pending connection so it does not stay readable forever, then re-arm.
      LOG_ERROR << "Acceptor::handleRead " << std::strerror(err)
                << ", closing pending connection to recover";
      if (idleFd_ >= 0) {
        ::close(idleFd_);
      }
      idleFd_ = ::accept(acceptSocket_.fd(), nullptr, nullptr);
      if (idleFd_ >= 0) {
        ::close(idleFd_);
      }
      idleFd_ = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
      break;
    }
    break;  // other errors were already logged by Socket::accept
  }
}

}  // namespace reactor
