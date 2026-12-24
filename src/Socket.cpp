#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "reactor/Socket.h"

#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>

#include "reactor/Log.h"

namespace reactor {

namespace {

void throwSystemError(const char* what) {
  const int err = errno;
  throw std::runtime_error(std::string(what) + ": " + std::strerror(err));
}

}  // namespace

Socket::~Socket() {
  if (sockfd_ >= 0) {
    ::close(sockfd_);
  }
}

void Socket::bindAddress(const InetAddress& localaddr) {
  if (::bind(sockfd_, localaddr.getSockAddr(), localaddr.getSockLen()) < 0) {
    throwSystemError("Socket::bind");
  }
}

void Socket::listen() {
  if (::listen(sockfd_, SOMAXCONN) < 0) {
    throwSystemError("Socket::listen");
  }
}

int Socket::accept(InetAddress* peeraddr) {
  struct sockaddr_in addr;
  std::memset(&addr, 0, sizeof addr);
  socklen_t addrlen = sizeof addr;
  const int connfd = ::accept4(sockfd_, reinterpret_cast<struct sockaddr*>(&addr),
                               &addrlen, SOCK_NONBLOCK | SOCK_CLOEXEC);
  if (connfd >= 0) {
    if (peeraddr != nullptr) {
      peeraddr->setSockAddr(addr);
    }
  } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR &&
             errno != ECONNABORTED) {
    LOG_ERROR << "Socket::accept failed: " << std::strerror(errno);
  }
  return connfd;
}

void Socket::shutdownWrite() {
  if (::shutdown(sockfd_, SHUT_WR) < 0) {
    LOG_ERROR << "Socket::shutdownWrite failed: " << std::strerror(errno);
  }
}

void Socket::setTcpNoDelay(bool on) {
  const int optval = on ? 1 : 0;
  if (::setsockopt(sockfd_, IPPROTO_TCP, TCP_NODELAY, &optval, sizeof optval) < 0) {
    LOG_WARN << "Socket::setTcpNoDelay failed: " << std::strerror(errno);
  }
}

void Socket::setReuseAddr(bool on) {
  const int optval = on ? 1 : 0;
  if (::setsockopt(sockfd_, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof optval) < 0) {
    LOG_WARN << "Socket::setReuseAddr failed: " << std::strerror(errno);
  }
}

void Socket::setReusePort(bool on) {
#ifdef SO_REUSEPORT
  const int optval = on ? 1 : 0;
  if (::setsockopt(sockfd_, SOL_SOCKET, SO_REUSEPORT, &optval, sizeof optval) < 0) {
    LOG_WARN << "Socket::setReusePort failed: " << std::strerror(errno);
  }
#else
  (void)on;
#endif
}

void Socket::setKeepAlive(bool on) {
  const int optval = on ? 1 : 0;
  if (::setsockopt(sockfd_, SOL_SOCKET, SO_KEEPALIVE, &optval, sizeof optval) < 0) {
    LOG_WARN << "Socket::setKeepAlive failed: " << std::strerror(errno);
  }
}

int Socket::createNonblockingOrDie(sa_family_t family) {
  const int sockfd = ::socket(family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, IPPROTO_TCP);
  if (sockfd < 0) {
    throwSystemError("Socket::createNonblocking");
  }
  return sockfd;
}

struct sockaddr_in Socket::getLocalAddr(int sockfd) {
  struct sockaddr_in localaddr;
  std::memset(&localaddr, 0, sizeof localaddr);
  socklen_t addrlen = sizeof localaddr;
  if (::getsockname(sockfd, reinterpret_cast<struct sockaddr*>(&localaddr), &addrlen) < 0) {
    LOG_ERROR << "Socket::getLocalAddr failed: " << std::strerror(errno);
  }
  return localaddr;
}

struct sockaddr_in Socket::getPeerAddr(int sockfd) {
  struct sockaddr_in peeraddr;
  std::memset(&peeraddr, 0, sizeof peeraddr);
  socklen_t addrlen = sizeof peeraddr;
  if (::getpeername(sockfd, reinterpret_cast<struct sockaddr*>(&peeraddr), &addrlen) < 0) {
    LOG_ERROR << "Socket::getPeerAddr failed: " << std::strerror(errno);
  }
  return peeraddr;
}

}  // namespace reactor
