#pragma once

#include <atomic>
#include <memory>
#include <string>
#include <unordered_map>

#include "reactor/Callbacks.h"
#include "reactor/InetAddress.h"
#include "reactor/Noncopyable.h"

namespace reactor {

class Acceptor;
class EventLoop;
class EventLoopThreadPool;
class TcpConnection;

// A multi-threaded TCP server:
//   - base loop: owns Acceptor, accepts new connections.
//   - IO loops (thread pool): each accepted connection is assigned to one loop
//     in round-robin order and stays there for its whole lifetime.
//   - a std::unordered_map keeps live connections; the hash table is only
//     touched from the base loop.
class TcpServer : Noncopyable {
 public:
  TcpServer(EventLoop* loop, const InetAddress& listenAddr, std::string name,
            bool reusePort = false);
  ~TcpServer();

  // Must be called before start().
  void setThreadNum(int numThreads);
  void setConnectionCallback(ConnectionCallback cb) { connectionCallback_ = std::move(cb); }
  void setMessageCallback(MessageCallback cb) { messageCallback_ = std::move(cb); }
  void setWriteCompleteCallback(WriteCompleteCallback cb) { writeCompleteCallback_ = std::move(cb); }
  void setThreadInitCallback(ThreadInitCallback cb) { threadInitCallback_ = std::move(cb); }

  // Starts IO threads and begins accepting. Safe to call once.
  void start();

  EventLoop* getLoop() const { return loop_; }
  const std::string& name() const { return name_; }
  const std::string& hostPort() const { return hostPort_; }
  size_t connectionCount() const { return connections_.size(); }

 private:
  void handleNewConnection(int sockfd, const InetAddress& peerAddr);
  void removeConnection(const TcpConnectionPtr& conn);
  void removeConnectionInLoop(const TcpConnectionPtr& conn);

  EventLoop* loop_;
  const std::string name_;
  const std::string hostPort_;
  std::atomic<bool> started_;

  std::unique_ptr<Acceptor> acceptor_;
  // Declared before connections_ so worker threads (which may still run
  // connection cleanup tasks) outlive the connection map during destruction.
  std::shared_ptr<EventLoopThreadPool> threadPool_;
  std::unordered_map<std::string, TcpConnectionPtr> connections_;

  ConnectionCallback connectionCallback_;
  MessageCallback messageCallback_;
  WriteCompleteCallback writeCompleteCallback_;
  ThreadInitCallback threadInitCallback_;

  uint64_t nextConnId_;
};

}  // namespace reactor
