#include "reactor/TcpServer.h"

#include <cassert>
#include <cstdio>
#include <utility>

#include "reactor/Acceptor.h"
#include "reactor/EventLoop.h"
#include "reactor/EventLoopThreadPool.h"
#include "reactor/Log.h"
#include "reactor/Socket.h"
#include "reactor/TcpConnection.h"

namespace reactor {

TcpServer::TcpServer(EventLoop* loop, const InetAddress& listenAddr, std::string name,
                     bool reusePort)
    : loop_(loop),
      name_(std::move(name)),
      hostPort_(listenAddr.toIpPort()),
      started_(false),
      acceptor_(new Acceptor(loop, listenAddr, reusePort)),
      threadPool_(std::make_shared<EventLoopThreadPool>(loop, name_)),
      connections_(),
      connectionCallback_(),
      messageCallback_(),
      writeCompleteCallback_(),
      threadInitCallback_(),
      nextConnId_(1) {
  acceptor_->setNewConnectionCallback(
      [this](int sockfd, const InetAddress& peerAddr) { handleNewConnection(sockfd, peerAddr); });
}

TcpServer::~TcpServer() {
  loop_->assertInLoopThread();
  LOG_INFO << "TcpServer::~TcpServer [" << name_ << "] destructing";
  // Hand every remaining connection over to its IO loop for cleanup. IO loops
  // are still running here; EventLoopThreadPool quits and joins them later.
  for (auto& item : connections_) {
    TcpConnectionPtr conn = item.second;
    item.second.reset();
    conn->getLoop()->runInLoop([conn] { conn->connectDestroyed(); });
  }
}

void TcpServer::setThreadNum(int numThreads) {
  assert(numThreads >= 0);
  threadPool_->setThreadNum(numThreads);
}

void TcpServer::start() {
  if (started_.exchange(true)) {
    return;
  }
  threadPool_->start(threadInitCallback_);
  loop_->runInLoop([this] { acceptor_->listen(); });
}

void TcpServer::handleNewConnection(int sockfd, const InetAddress& peerAddr) {
  loop_->assertInLoopThread();
  EventLoop* ioLoop = threadPool_->getNextLoop();

  char buf[80];
  std::snprintf(buf, sizeof buf, ":%s#%lu", hostPort_.c_str(),
                static_cast<unsigned long>(nextConnId_));
  ++nextConnId_;
  const std::string connName = name_ + buf;

  LOG_INFO << "TcpServer::newConnection [" << name_ << "] - new connection [" << connName
           << "] from " << peerAddr.toIpPort() << " assigned to "
           << ioLoop << (ioLoop == loop_ ? " (base loop)" : " (IO thread)");

  const InetAddress localAddr(Socket::getLocalAddr(sockfd));
  TcpConnectionPtr conn =
      std::make_shared<TcpConnection>(ioLoop, connName, sockfd, localAddr, peerAddr);
  connections_[connName] = conn;
  conn->setConnectionCallback(connectionCallback_);
  conn->setMessageCallback(messageCallback_);
  conn->setWriteCompleteCallback(writeCompleteCallback_);
  conn->setCloseCallback([this](const TcpConnectionPtr& c) { removeConnection(c); });
  ioLoop->runInLoop([conn] { conn->connectEstablished(); });
}

void TcpServer::removeConnection(const TcpConnectionPtr& conn) {
  // Called from the connection's IO thread; hop to the base loop where
  // connections_ lives.
  loop_->runInLoop([this, conn] { removeConnectionInLoop(conn); });
}

void TcpServer::removeConnectionInLoop(const TcpConnectionPtr& conn) {
  loop_->assertInLoopThread();
  LOG_INFO << "TcpServer::removeConnectionInLoop [" << name_ << "] - connection "
           << conn->name();
  connections_.erase(conn->name());
  EventLoop* ioLoop = conn->getLoop();
  // Keep conn alive until its channel has been removed from the poller.
  ioLoop->queueInLoop([conn] { conn->connectDestroyed(); });
}

}  // namespace reactor
