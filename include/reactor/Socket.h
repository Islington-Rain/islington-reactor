#pragma once

#include <sys/socket.h>

#include "reactor/InetAddress.h"
#include "reactor/Noncopyable.h"

namespace reactor {

// RAII wrapper around a socket file descriptor.
class Socket : Noncopyable {
 public:
  explicit Socket(int sockfd) : sockfd_(sockfd) {}
  ~Socket();

  int fd() const { return sockfd_; }

  void bindAddress(const InetAddress& localaddr);
  void listen();
  // accept4() with SOCK_NONBLOCK | SOCK_CLOEXEC; returns -1 on error.
  int accept(InetAddress* peeraddr);

  void shutdownWrite();

  void setTcpNoDelay(bool on);
  void setReuseAddr(bool on);
  void setReusePort(bool on);
  void setKeepAlive(bool on);

  // Creates a non-blocking, close-on-exec TCP socket. Aborts on failure.
  static int createNonblockingOrDie(sa_family_t family);

  static struct sockaddr_in getLocalAddr(int sockfd);
  static struct sockaddr_in getPeerAddr(int sockfd);

 private:
  const int sockfd_;
};

}  // namespace reactor
