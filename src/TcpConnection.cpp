#include "reactor/TcpConnection.h"

#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <cstring>
#include <utility>
#include <vector>

#include "reactor/EventLoop.h"
#include "reactor/Log.h"

namespace reactor {

TcpConnection::TcpConnection(EventLoop* loop, std::string name, int sockfd,
                             const InetAddress& localAddr, const InetAddress& peerAddr)
    : loop_(loop),
      name_(std::move(name)),
      state_(kConnecting),
      localAddr_(localAddr),
      peerAddr_(peerAddr),
      socket_(new Socket(sockfd)),
      channel_(loop, sockfd),
      connectionCallback_(),
      messageCallback_(),
      writeCompleteCallback_(),
      highWaterMarkCallback_(),
      closeCallback_(),
      highWaterMark_(kDefaultHighWaterMark),
      inputBuffer_(),
      outputBuffer_() {
  channel_.setReadCallback([this](Timestamp receiveTime) { handleRead(receiveTime); });
  channel_.setWriteCallback([this] { handleWrite(); });
  channel_.setCloseCallback([this] { handleClose(); });
  channel_.setErrorCallback([this] { handleError(); });
  LOG_DEBUG << "TcpConnection ctor [" << name_ << "] fd=" << sockfd;
}

TcpConnection::~TcpConnection() {
  LOG_DEBUG << "TcpConnection dtor [" << name_ << "] fd=" << channel_.fd()
            << " state=" << static_cast<int>(state());
}

void TcpConnection::setHighWaterMarkCallback(HighWaterMarkCallback cb, size_t highWaterMark) {
  highWaterMarkCallback_ = std::move(cb);
  highWaterMark_ = highWaterMark;
}

void TcpConnection::send(const void* data, size_t len) {
  if (state() == kDisconnected) {
    return;
  }
  if (loop_->isInLoopThread()) {
    sendInLoop(data, len);
  } else {
    std::string copied(static_cast<const char*>(data), len);
    loop_->runInLoop([self = shared_from_this(), msg = std::move(copied)] {
      self->sendInLoop(msg.data(), msg.size());
    });
  }
}

void TcpConnection::send(const std::string& message) {
  send(message.data(), message.size());
}

void TcpConnection::send(Buffer* buf) {
  if (state() == kDisconnected) {
    return;
  }
  if (loop_->isInLoopThread()) {
    sendInLoop(buf->peek(), buf->readableBytes());
    buf->retrieveAll();
  } else {
    // Caller must not touch buf concurrently; the string copy makes the
    // hand-off to the IO thread safe.
    const std::string message = buf->retrieveAllAsString();
    send(message);
  }
}

void TcpConnection::shutdown() {
  if (state() == kConnected) {
    setState(kDisconnecting);
    loop_->runInLoop([self = shared_from_this()] { self->shutdownInLoop(); });
  }
}

void TcpConnection::forceClose() {
  if (state() == kConnected || state() == kDisconnecting) {
    loop_->runInLoop([self = shared_from_this()] { self->forceCloseInLoop(); });
  }
}

void TcpConnection::startRead() {
  loop_->assertInLoopThread();
  if (!channel_.isReading()) {
    channel_.enableReading();
  }
}

void TcpConnection::stopRead() {
  loop_->assertInLoopThread();
  if (channel_.isReading()) {
    channel_.disableReading();
  }
}

void TcpConnection::connectEstablished() {
  loop_->assertInLoopThread();
  assert(state() == kConnecting);
  setState(kConnected);
  channel_.tie(shared_from_this());
  channel_.enableReading();
  if (connectionCallback_) {
    connectionCallback_(shared_from_this());
  }
}

void TcpConnection::connectDestroyed() {
  loop_->assertInLoopThread();
  if (state() == kConnected) {
    setState(kDisconnected);
    channel_.disableAll();
    if (connectionCallback_) {
      connectionCallback_(shared_from_this());
    }
  }
  channel_.remove();
}

void TcpConnection::handleRead(Timestamp receiveTime) {
  loop_->assertInLoopThread();
  int savedErrno = 0;
  // Loop until EAGAIN/EOF: required by ET mode, harmless (and slightly more
  // efficient) in LT mode. Each read may deliver several application messages.
  for (;;) {
    const ssize_t n = inputBuffer_.readFd(channel_.fd(), &savedErrno);
    if (n > 0) {
      if (messageCallback_) {
        messageCallback_(shared_from_this(), &inputBuffer_, receiveTime);
      }
      const State s = state();
      if (s == kDisconnected) {
        break;
      }
    } else if (n == 0) {
      handleClose();
      break;
    } else {
      if (savedErrno != EAGAIN && savedErrno != EWOULDBLOCK && savedErrno != EINTR) {
        errno = savedErrno;
        handleError();
      }
      break;
    }
  }
}

void TcpConnection::handleWrite() {
  loop_->assertInLoopThread();
  if (!channel_.isWriting()) {
    return;
  }
  while (outputBuffer_.readableBytes() > 0) {
    const ssize_t n = ::write(channel_.fd(), outputBuffer_.peek(),
                              outputBuffer_.readableBytes());
    if (n > 0) {
      outputBuffer_.retrieve(static_cast<size_t>(n));
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      break;
    } else {
      if (n < 0) {
        LOG_ERROR << "TcpConnection::handleWrite [" << name_
                  << "] write failed: " << std::strerror(errno);
      }
      handleError();
      return;
    }
  }
  if (outputBuffer_.readableBytes() == 0) {
    channel_.disableWriting();
    if (state() == kDisconnected) {
      return;
    }
    if (writeCompleteCallback_) {
      writeCompleteCallback_(shared_from_this());
    }
    if (state() == kDisconnecting) {
      shutdownInLoop();
    }
  }
}

void TcpConnection::handleClose() {
  loop_->assertInLoopThread();
  if (state() == kDisconnected) {
    return;
  }
  LOG_DEBUG << "TcpConnection::handleClose [" << name_
            << "] state=" << static_cast<int>(state());
  assert(state() == kConnected || state() == kDisconnecting);
  setState(kDisconnected);
  channel_.disableAll();

  TcpConnectionPtr guardThis(shared_from_this());
  if (connectionCallback_) {
    connectionCallback_(guardThis);
  }
  // TcpServer removes the connection from its map; the object stays alive
  // until connectDestroyed() runs in the IO loop.
  if (closeCallback_) {
    closeCallback_(guardThis);
  }
}

void TcpConnection::handleError() {
  loop_->assertInLoopThread();
  int err = 0;
  socklen_t optlen = sizeof err;
  if (::getsockopt(channel_.fd(), SOL_SOCKET, SO_ERROR, &err, &optlen) < 0) {
    err = errno;
  }
  if (err != 0) {
    LOG_ERROR << "TcpConnection::handleError [" << name_
              << "] SO_ERROR=" << std::strerror(err);
  }
  if (state() != kDisconnected) {
    handleClose();
  }
}

void TcpConnection::sendInLoop(const void* data, size_t len) {
  loop_->assertInLoopThread();
  if (state() == kDisconnected) {
    LOG_WARN << "TcpConnection::sendInLoop called on disconnected connection [" << name_ << "]";
    return;
  }

  ssize_t nwrote = 0;
  size_t remaining = len;
  bool faultError = false;

  // Fast path: nothing queued and no pending write, try write() directly.
  if (!channel_.isWriting() && outputBuffer_.readableBytes() == 0) {
    if (len > 0) {
      nwrote = ::write(channel_.fd(), data, len);
    }
    if (nwrote >= 0) {
      remaining = len - static_cast<size_t>(nwrote);
      if (remaining == 0 && writeCompleteCallback_) {
        // Queue the callback to avoid re-entrancy inside send().
        loop_->queueInLoop([self = shared_from_this(), cb = writeCompleteCallback_] {
          if (self->state() != kDisconnected) {
            cb(self);
          }
        });
      }
    } else {
      nwrote = 0;
      if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
        LOG_ERROR << "TcpConnection::sendInLoop [" << name_
                  << "] write failed: " << std::strerror(errno);
        faultError = true;
      }
    }
  }

  if (faultError) {
    loop_->queueInLoop([self = shared_from_this()] { self->forceCloseInLoop(); });
    return;
  }

  if (remaining > 0) {
    const size_t oldLen = outputBuffer_.readableBytes();
    if (oldLen + remaining >= highWaterMark_ && oldLen < highWaterMark_ &&
        highWaterMarkCallback_) {
      loop_->queueInLoop([self = shared_from_this(), cb = highWaterMarkCallback_,
                          newLen = oldLen + remaining] { cb(self, newLen); });
    }
    outputBuffer_.append(static_cast<const char*>(data) + nwrote, remaining);
    if (!channel_.isWriting()) {
      channel_.enableWriting();
    }
  }
}

void TcpConnection::sendInLoop(const std::string& message) {
  sendInLoop(message.data(), message.size());
}

void TcpConnection::shutdownInLoop() {
  loop_->assertInLoopThread();
  if (!channel_.isWriting()) {
    if (state() == kConnected || state() == kDisconnecting) {
      socket_->shutdownWrite();
    }
  }
}

void TcpConnection::forceCloseInLoop() {
  loop_->assertInLoopThread();
  if (state() == kConnected || state() == kDisconnecting) {
    handleClose();
  }
}

}  // namespace reactor
