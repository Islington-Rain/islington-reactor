#include "reactor/InetAddress.h"

#include <arpa/inet.h>

#include <cstdio>
#include <cstring>

namespace reactor {

InetAddress::InetAddress(uint16_t port, bool loopbackOnly) {
  std::memset(&addr_, 0, sizeof addr_);
  addr_.sin_family = AF_INET;
  addr_.sin_addr.s_addr = loopbackOnly ? htonl(INADDR_LOOPBACK) : htonl(INADDR_ANY);
  addr_.sin_port = htons(port);
}

InetAddress::InetAddress(const std::string& ip, uint16_t port) {
  std::memset(&addr_, 0, sizeof addr_);
  addr_.sin_family = AF_INET;
  addr_.sin_port = htons(port);
  if (::inet_pton(AF_INET, ip.c_str(), &addr_.sin_addr) != 1) {
    addr_.sin_addr.s_addr = htonl(INADDR_ANY);
  }
}

std::string InetAddress::toIp() const {
  char buf[INET_ADDRSTRLEN] = {0};
  ::inet_ntop(AF_INET, &addr_.sin_addr, buf, sizeof buf);
  return buf;
}

std::string InetAddress::toIpPort() const {
  char buf[64];
  std::snprintf(buf, sizeof buf, "%s:%u", toIp().c_str(), static_cast<unsigned>(port()));
  return buf;
}

uint16_t InetAddress::port() const {
  return ntohs(addr_.sin_port);
}

}  // namespace reactor
