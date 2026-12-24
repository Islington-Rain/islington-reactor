#pragma once

#include <functional>
#include <memory>
#include <string>

#include "reactor/Timestamp.h"

namespace reactor {

class Buffer;
class EventLoop;
class InetAddress;
class TcpConnection;

using TcpConnectionPtr = std::shared_ptr<TcpConnection>;

using ConnectionCallback = std::function<void(const TcpConnectionPtr&)>;
using CloseCallback = std::function<void(const TcpConnectionPtr&)>;
using WriteCompleteCallback = std::function<void(const TcpConnectionPtr&)>;
using HighWaterMarkCallback = std::function<void(const TcpConnectionPtr&, size_t)>;

using MessageCallback =
    std::function<void(const TcpConnectionPtr&, Buffer*, Timestamp)>;

using TimerCallback = std::function<void()>;
using ThreadInitCallback = std::function<void(EventLoop*)>;

}  // namespace reactor
