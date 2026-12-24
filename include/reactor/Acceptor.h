#pragma once

#include <functional>

#include "reactor/Channel.h"
#include "reactor/InetAddress.h"
#include "reactor/Noncopyable.h"
#include "reactor/Socket.h"

namespace reactor {

class EventLoop;

// Accepts new TCP connections on a listening socket.
// Runs in the thread that owns its EventLoop (the TcpServer's base loop).
class Acceptor : Noncopyable {
 public:
  using NewConnectionCallback = std::function<void(int sockfd, const InetAddress&)>;

  Acceptor(EventLoop* loop, const InetAddress& listenAddr, bool reusePort = false);
  ~Acceptor();

  void setNewConnectionCallback(NewConnectionCallback cb) {
    newConnectionCallback_ = std::move(cb);
  }

  bool listening() const { return listening_; }
  // Binds are done in the constructor; listen() starts accepting.
  void listen();

 private:
  void handleRead();

  EventLoop* loop_;
  Socket acceptSocket_;
  Channel acceptChannel_;
  NewConnectionCallback newConnectionCallback_;
  bool listening_;
  // Reserved fd used to recover from EMFILE/ENFILE without busy-looping.
  int idleFd_;
};

}  // namespace reactor
