#pragma once

#include <atomic>
#include <memory>
#include <string>

#include "reactor/Buffer.h"
#include "reactor/Callbacks.h"
#include "reactor/Channel.h"
#include "reactor/InetAddress.h"
#include "reactor/Noncopyable.h"
#include "reactor/Socket.h"

namespace reactor {

class EventLoop;

// A TCP connection owned by TcpServer and driven by a single EventLoop.
//
// Lifecycle is managed with std::shared_ptr; the channel is tied to the
// connection (Channel::tie) so callbacks can never outlive the object.
//
// State machine:
//   kConnecting ---> kConnected ---> kDisconnecting ---> kDisconnected
//        |                |                                  ^
//        +----------------+----------------------------------+
class TcpConnection : Noncopyable,
                      public std::enable_shared_from_this<TcpConnection> {
 public:
  enum State { kConnecting, kConnected, kDisconnecting, kDisconnected };

  static const size_t kDefaultHighWaterMark = 64 * 1024 * 1024;

  TcpConnection(EventLoop* loop, std::string name, int sockfd,
                const InetAddress& localAddr, const InetAddress& peerAddr);
  ~TcpConnection();

  EventLoop* getLoop() const { return loop_; }
  const std::string& name() const { return name_; }
  const InetAddress& localAddress() const { return localAddr_; }
  const InetAddress& peerAddress() const { return peerAddr_; }

  bool connected() const { return state_.load() == kConnected; }

  // Thread-safe: may be called from any thread.
  void send(const void* data, size_t len);
  void send(const std::string& message);

  // Loop thread only: sends the readable bytes of buf and consumes them.
  void send(Buffer* buf);

  // Thread-safe: half-close after all pending output is flushed.
  void shutdown();
  // Thread-safe: close immediately.
  void forceClose();

  void startRead();
  void stopRead();
  bool isReading() const { return channel_.isReading(); }

  void setConnectionCallback(ConnectionCallback cb) { connectionCallback_ = std::move(cb); }
  void setMessageCallback(MessageCallback cb) { messageCallback_ = std::move(cb); }
  void setWriteCompleteCallback(WriteCompleteCallback cb) { writeCompleteCallback_ = std::move(cb); }
  void setCloseCallback(CloseCallback cb) { closeCallback_ = std::move(cb); }
  void setHighWaterMarkCallback(HighWaterMarkCallback cb, size_t highWaterMark);

  // Called by TcpServer.
  void connectEstablished();
  void connectDestroyed();

 private:
  void handleRead(Timestamp receiveTime);
  void handleWrite();
  void handleClose();
  void handleError();

  void sendInLoop(const void* data, size_t len);
  void sendInLoop(const std::string& message);
  void shutdownInLoop();
  void forceCloseInLoop();
  void setState(State state) { state_.store(state); }
  State state() const { return state_.load(); }

  EventLoop* loop_;
  const std::string name_;
  std::atomic<State> state_;
  const InetAddress localAddr_;
  const InetAddress peerAddr_;

  std::unique_ptr<Socket> socket_;
  Channel channel_;

  ConnectionCallback connectionCallback_;
  MessageCallback messageCallback_;
  WriteCompleteCallback writeCompleteCallback_;
  HighWaterMarkCallback highWaterMarkCallback_;
  CloseCallback closeCallback_;
  size_t highWaterMark_;

  Buffer inputBuffer_;
  Buffer outputBuffer_;
};

}  // namespace reactor
