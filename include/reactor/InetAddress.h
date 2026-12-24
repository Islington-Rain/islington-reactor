#pragma once

#include <netinet/in.h>
#include <sys/socket.h>

#include <cstdint>
#include <string>

namespace reactor {

// Wrapper around sockaddr_in (IPv4).
class InetAddress {
 public:
  // Constructs a loopback/any-address IPv4 endpoint with the given host-order port.
  explicit InetAddress(uint16_t port = 0, bool loopbackOnly = false);

  // Constructs from dotted-decimal IP string and host-order port.
  InetAddress(const std::string& ip, uint16_t port);

  explicit InetAddress(const struct sockaddr_in& addr) : addr_(addr) {}

  sa_family_t family() const { return addr_.sin_family; }
  std::string toIp() const;
  std::string toIpPort() const;
  uint16_t port() const;  // host byte order

  const struct sockaddr* getSockAddr() const {
    return static_cast<const struct sockaddr*>(
        static_cast<const void*>(&addr_));
  }
  void setSockAddr(const struct sockaddr_in& addr) { addr_ = addr; }
  socklen_t getSockLen() const { return sizeof addr_; }

  const struct sockaddr_in& sockaddrIn() const { return addr_; }

 private:
  struct sockaddr_in addr_;
};

}  // namespace reactor
