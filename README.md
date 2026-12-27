# islington-reactor

[![C++17](https://img.shields.io/badge/C++-17-00599C?logo=cplusplus&logoColor=white)](#)
[![Platform](https://img.shields.io/badge/platform-Linux-FCC624?logo=linux&logoColor=black)](#)
[![Build](https://img.shields.io/badge/build-CMake-064F8C?logo=cmake&logoColor=white)](#)
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)

一个从零实现的 **C++17 Reactor 网络库**：基于 `epoll`（LT/ET）与 `poll` 双后端、`one loop per thread` 线程模型、`timerfd` 定时器与 per-connection 读写缓冲，配套 echo / HTTP / timer 示例、单元测试与压测工具。

> 学习笔记整理自 [islingtonrain.online](https://islingtonrain.online) 中「Linux 系统编程 / 网络编程 / 数据结构」部分，并在这里落成可编译、可运行、可压测的完整项目。

---

## 特性

- **Reactor 核心**：`EventLoop` + `Channel` + `Poller`，事件注册与回调分发解耦，一个线程一个事件循环。
- **双 I/O 多路复用后端**：`EpollPoller`（`epoll_create1` + 红黑树/就绪链表，O(1) 的就绪事件获取）与 `PollPoller`（无 1024 fd 上限的兼容后端），通过环境变量 `REACTOR_POLLER=poll` 切换。
- **LT / ET 双触发模式**：`REACTOR_EPOLL_MODE=et` 开启边缘触发；所有 fd 均为非阻塞，读/写/accept/timerfd/eventfd 处理函数都循环到 `EAGAIN`，满足 ET 的硬性要求。
- **one loop per thread + 线程池**：主线程只负责 `accept`，`EventLoopThreadPool` 以轮询方式把新连接固定分配到某个 IO 线程。
- **跨线程任务投递**：`runInLoop` / `queueInLoop` + `eventfd` 唤醒，支持在其他线程安全地调用 `TcpConnection::send` / `shutdown` / `forceClose`。
- **定时器**：`timerfd` + 最小堆（`std::set` 按 `(expiration, id)` 排序），支持一次性、周期定时器，可在回调内取消自己。
- **连接生命周期管理**：`std::shared_ptr<TcpConnection>` + `Channel::tie` 防止回调期间对象被销毁；发送缓冲有高水位回调（背压）；支持半关闭 `shutdown()`。
- **应用缓冲**：`Buffer` 采用 `readerIndex/writerIndex` 双指针 + `readv` 栈上 64KB 临时区，读路径零多余拷贝。
- **示例**：`echo_server`、`http_server`（手写 HTTP/1.1 解析，支持 keep-alive 与 pipelining）、`timer_server`。
- **质量保障**：`tests/` 单元测试（Buffer、EventLoop/Timer/跨线程任务），`benchmarks/` 压测脚本与延迟分位统计工具，`-Wall -Wextra -Wpedantic` 零警告。

---

## 架构

```mermaid
flowchart TB
    subgraph Main["Base EventLoop (main thread)"]
        A[Acceptor] -->|new connection| TS[TcpServer]
        TS -->|round-robin| POOL[EventLoopThreadPool]
    end

    subgraph IO["IO EventLoop thread x N (one loop per thread)"]
        EL[EventLoop::loop]
        P[Poller: EpollPoller / PollPoller]
        TQ[TimerQueue: timerfd + min-heap]
        WF[eventfd wakeup]
        EL --> P
        EL --> TQ
        EL --> WF
        P -->|ready events| CH[Channel::handleEvent]
        CH --> TC[TcpConnection]
    end

    POOL --> EL
    TC -->|read| IB[Buffer inputBuffer_]
    TC -->|write| OB[Buffer outputBuffer_]
    IB -->|MessageCallback| USER[User callbacks]
    OB -->|EPOLLOUT| CH
```

一次请求在库内的流转：

```mermaid
sequenceDiagram
    participant C as Client
    participant E as EventLoop (IO thread)
    participant P as EpollPoller
    participant T as TcpConnection
    participant U as User MessageCallback
    C->>P: TCP data arrives
    E->>P: epoll_wait(timeout from TimerQueue)
    P-->>E: ready fd list (O(1) from ready list)
    E->>T: Channel::handleEvent -> handleRead
    T->>T: inputBuffer_.readFd() loop until EAGAIN
    T->>U: messageCallback(conn, &inputBuffer_, time)
    U->>T: conn->send(...) -> sendInLoop
    T->>C: write() directly, or buffer + enableWriting (EPOLLOUT)
```

目录结构：

```text
.
├── CMakeLists.txt
├── LICENSE
├── README.md
├── include/reactor/          # 对外公开头文件
│   ├── Acceptor.h            # 监听 socket 与 accept 循环
│   ├── Buffer.h              # 连接级读写缓冲
│   ├── Callbacks.h           # 回调类型别名
│   ├── Channel.h             # fd 事件分发器
│   ├── CurrentThread.h       # gettid 缓存
│   ├── EpollPoller.h         # epoll 后端（LT/ET）
│   ├── EventLoop.h           # 事件循环 / 定时器 / 跨线程任务
│   ├── EventLoopThread.h     # 带 EventLoop 的线程
│   ├── EventLoopThreadPool.h # IO 线程池（round-robin）
│   ├── InetAddress.h         # sockaddr_in 封装
│   ├── Log.h                 # 轻量日志（环境变量控制级别）
│   ├── Noncopyable.h
│   ├── PollPoller.h          # poll 后端（兼容备选）
│   ├── Poller.h              # 多路复用抽象接口
│   ├── Socket.h              # RAII socket 封装
│   ├── TcpConnection.h       # 连接状态机与收发
│   ├── TcpServer.h           # 多线程 TCP 服务器
│   ├── TimerQueue.h          # timerfd + 最小堆定时器
│   └── Timestamp.h           # CLOCK_MONOTONIC 时间戳
├── src/                      # 与头文件一一对应的 .cpp 实现
├── examples/
│   ├── echo_server.cpp
│   ├── http_server.cpp
│   └── timer_server.cpp
├── benchmarks/
│   ├── echo_bench.cpp        # poll 驱动的 ping-pong 压测客户端
│   ├── run_benchmarks.sh     # 一键压测脚本（LT/ET、多并发）
│   └── README.md
└── tests/
    ├── test_buffer.cpp
    └── test_eventloop.cpp
```

---

## 快速开始

**环境要求**：Linux（依赖 `epoll`、`timerfd`、`eventfd`、`accept4`），CMake ≥ 3.14，支持 C++17 的 GCC ≥ 7 / Clang ≥ 5。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

# 单元测试
ctest --test-dir build --output-on-failure
```

运行示例：

```bash
./build/timer_server                  # 观察周期定时器、自取消与一次性定时器
./build/echo_server 8888 4            # 8888 端口，4 个 IO 线程（0 = 全部在 base loop）
./build/http_server 8080 2            # 浏览器或 curl 访问
curl -i http://127.0.0.1:8080/
curl -i http://127.0.0.1:8080/hello
```

切换 I/O 多路复用后端与触发模式：

```bash
REACTOR_POLLER=poll ./build/echo_server 8888 2      # 使用 poll(2) 后端
REACTOR_EPOLL_MODE=et ./build/echo_server 8888 2    # epoll 边缘触发
REACTOR_LOG_LEVEL=debug ./build/echo_server 8888 2  # trace|debug|info|warn|error|fatal
```

### 在自己的项目中使用

```bash
cmake --install build --prefix /usr/local   # 安装库、头文件与 CMake package config
```

```cpp
#include "reactor/EventLoop.h"
#include "reactor/TcpServer.h"

int main() {
  reactor::EventLoop loop;
  reactor::InetAddress addr(9000);
  reactor::TcpServer server(&loop, addr, "MyServer");
  server.setThreadNum(4);
  server.setMessageCallback([](const reactor::TcpConnectionPtr& conn,
                               reactor::Buffer* buf, reactor::Timestamp) {
    conn->send(buf->peek(), buf->readableBytes());  // echo
    buf->retrieveAll();
  });
  server.start();
  loop.loop();
}
```

---

## 核心设计

### 1. EventLoop：一线程一循环

`EventLoop::loop()` 的每一轮做三件事：

1. 从 `TimerQueue` 取出最近一个定时器的剩余毫秒数作为 `poll` 超时（无定时器时为兜底值 10s）；
2. `Poller::poll()` 等待就绪事件并逐个调用 `Channel::handleEvent()`；
3. `doPendingFunctors()` 执行其他线程投递过来的任务。

- **线程归属**：构造时记录 `gettid()`，`assertInLoopThread()` 在 debug 下校验；每个线程至多一个 `EventLoop`（`thread_local` 校验）。
- **跨线程唤醒**：`queueInLoop()` 把任务放进 `pendingFunctors_`（互斥锁保护），若调用方不是 loop 线程则向 `eventfd` 写 1 唤醒阻塞在 `epoll_wait` 的循环。
- **退出清理**：`quit()` 只置原子标志并唤醒；`loop()` 退出前会把队列中剩余任务（例如 `TcpConnection::connectDestroyed`）全部排空，避免析构阶段悬空。

### 2. Channel & Poller：事件分发与后端解耦

- `Channel` 是「fd + 关心的事件 + 回调」的绑定，`index()` 字段由后端自由解释（epoll 中表示 New/Added/Deleted，poll 中表示数组下标）。
- `EpollPoller` 使用 `epoll_create1(EPOLL_CLOEXEC)`，`events_` 初始 64 并在打满时翻倍；`EPOLLIN|EPOLLPRI`、`EPOLLOUT`、`EPOLLERR|EPOLLHUP` 映射为 `poll` 风格事件位，因此 `Channel` 对两个后端完全无感知。
- `PollPoller` 删除 fd 时用「与末尾交换 + 修正被移动 Channel 的 index」做到 O(1)；`poll()` 每轮全量扫描，与笔记中「全量拷贝 + 线性扫描」的结论一致。

### 3. LT vs ET

| | LT（默认） | ET（`REACTOR_EPOLL_MODE=et`） |
|---|---|---|
| 通知方式 | fd 只要可读/可写就持续上报 | 仅在状态变化时上报一次 |
| 读处理 | 读一次也能推进；本库统一循环读到 `EAGAIN` | **必须**循环读到 `EAGAIN`，否则数据滞留且不再收到通知 |
| 写处理 | `EPOLLOUT` 触发后循环写直到缓冲空或 `EAGAIN` | 同左 |
| 本库保证 | 所有 fd 非阻塞（`SOCK_NONBLOCK`/`accept4`/`TFD_NONBLOCK`/`EFD_NONBLOCK`）；`Acceptor`、`TimerQueue`、唤醒 `eventfd`、`TcpConnection::handleRead/handleWrite` 全部循环到 `EAGAIN` | 同左 |

### 4. Buffer：读写指针 + readv

`Buffer` 内部是一个 `std::vector<char>`，划分为 `prependable | readable | writable` 三段：

- `retrieve(n)` 只移动 `readerIndex_`，不搬数据；
- `makeSpace()` 在可写空间不足时优先把可读数据 `memmove` 到头部（保留 8 字节 prepend 余量），仍不够才 `resize`；
- `readFd()` 用 `readv` 同时指向可写区和栈上 64KB 临时区，一次系统调用尽量多读，临时区多出的部分再 `append`。

### 5. TimerQueue：timerfd + 最小堆

- 每个 EventLoop 一个 `timerfd`（`CLOCK_MONOTONIC`），与普通 fd 一起进入同一个 epoll 集合，事件循环无需额外线程。
- 定时器按 `(expiration, id)` 存入 `std::set`，`begin()` 即最早到期者；`timersById_` 哈希表保证 `cancel()` O(1) 定位。
- 周期定时器在调用回调**之前**以同一 id 重新入堆，因此回调里 `cancel(id)` 可以停掉自己；下一次到期时间基于当前时间顺延，避免回调变慢时出现「补发风暴」。
- 时间戳统一使用 `CLOCK_MONOTONIC` 微秒，不受系统改时影响。

### 6. TcpConnection：状态机、生命周期与背压

```mermaid
stateDiagram-v2
    [*] --> kConnecting
    kConnecting --> kConnected: connectEstablished()
    kConnected --> kDisconnecting: shutdown()
    kConnected --> kDisconnected: peer close / error / forceClose()
    kDisconnecting --> kDisconnected: 输出刷完并 shutdownWrite 后对端关闭
    kDisconnected --> [*]: connectDestroyed() 移出 Poller
```

- **创建与销毁**：`TcpServer` 在 base loop 中 `make_shared<TcpConnection>`（绑定到某个 IO loop），随后 `ioLoop->runInLoop(connectEstablished)`；关闭时 `handleClose()` 通知 `TcpServer` 从连接表移除，再 `queueInLoop(connectDestroyed)` 把 channel 从 poller 摘除，最后一个 `shared_ptr` 析构。
- **防悬空**：`connectEstablished()` 时 `channel_.tie(shared_from_this())`，`Channel::handleEvent` 期间持有 `shared_ptr`，即使回调把连接从 `TcpServer` 移除，当前调用栈上的对象仍然有效。
- **发送路径**：`send()` 线程安全——本线程直接 `sendInLoop`，其他线程拷贝数据后 `runInLoop`；`sendInLoop` 在输出缓冲为空且未注册 `EPOLLOUT` 时先尝试一次 `write()`（fast path），剩余部分进 `outputBuffer_` 并 `enableWriting()`，等 `handleWrite()` 写完后 `disableWriting()` 并触发 `WriteCompleteCallback`。
- **背压**：输出缓冲超过高水位（默认 64 MiB）时触发 `HighWaterMarkCallback`，业务层可据此限流或断开慢连接。
- **半关闭**：`shutdown()` 在输出缓冲写完后才 `shutdown(fd, SHUT_WR)`，不会丢掉未发送的响应（`http_server` 的 `Connection: close` 就依赖这一点）。

### 7. 线程模型

- base loop：`Acceptor` 监听端口，`accept4` 拿到非阻塞 fd 后交给 `EventLoopThreadPool::getNextLoop()`（轮询）。
- IO loop：每个连接一辈子只属于一个 loop，连接上的所有回调都在该 loop 线程执行，因此 `TcpConnection` 的成员（Buffer、状态机）无需加锁；唯一跨线程访问点是 `send/shutdown/forceClose`，它们都通过 `runInLoop` 切回所属 loop。
- 连接表 `connections_` 是 `std::unordered_map<std::string, TcpConnectionPtr>`，只在 base loop 线程读写。

---

## 与学习笔记的对应关系

| 笔记中的知识点 | 在本项目中的落点 |
|---|---|
| select 的 1024 上限 / 每轮重建 / 全量拷贝；poll 的改进与线性扫描；epoll 红黑树 + 就绪链表 O(1) | `Poller.h` 抽象出统一接口，`EpollPoller` 与 `PollPoller` 两套实现；`EventLoop::loop` 只依赖抽象 |
| ET 必须配非阻塞 fd，并且 `while` 循环读到 `EAGAIN` | `TcpConnection::handleRead/handleWrite`、`Acceptor::handleRead`、`TimerQueue::handleRead`、`EventLoop::handleWakeupRead` 全部循环到 `EAGAIN` |
| Reactor 模型与 one loop per thread + thread pool | `EventLoop`、`Channel`、`EventLoopThread`、`EventLoopThreadPool`、`TcpServer` 的整体结构 |
| I/O 多路复用 = 一个线程监听多个 fd | 单 IO 线程通过 `epoll_wait` 同时驱动成百上千个 `TcpConnection` |
| 条件变量/互斥锁保护共享队列 | `EventLoop::pendingFunctors_` + `std::mutex`（唤醒用 `eventfd` 替代条件变量） |
| 生产者消费者有界队列、环形缓冲 | `Buffer` 的循环使用与 `makeSpace` 压缩；`TimerQueue` 的最小堆；`connections_`/`channels_` 哈希表 |
| TCP 字节流「粘包」需要应用层定界 | `http_server.cpp` 在 `Buffer` 上按 `\r\n\r\n` + `Content-Length` 切分请求，并处理半包与 pipelining |
| SIGPIPE 处理、EINTR 重试、非阻塞 accept | `echo_server`/`http_server` 忽略 `SIGPIPE`；`Socket::accept` 与各读写循环处理 `EINTR`/`EAGAIN`；`Acceptor` 处理 `EMFILE`（预留 idle fd） |

---

## 压测

```bash
./benchmarks/run_benchmarks.sh
# 生成 benchmarks/results/<timestamp>.md，包含 LT / ET 两种模式、不同并发下的
# req/s、MiB/s 与 avg / p50 / p99 / p99.9 延迟
```

或手动运行：

```bash
./build/echo_server 8888 4 &
./build/echo_bench --port 8888 --conns 256 --threads 2 --size 64 --seconds 5
```

`echo_bench` 每个连接保持 1 个在途请求（ping-pong），用 `poll` 驱动多个连接，统计吞吐与客户端观测到的 RTT 分位数。详细口径与注意事项见 [`benchmarks/README.md`](benchmarks/README.md)。

一次 Ubuntu 26.04 / g++ 15 的实机跑分与质量检查已整理进 [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md)：4 IO 线程、256 并发长连接下 epoll LT 达到 **56,487 req/s**（p99 5.34 ms，零错误），`ctest` 2/2 通过，ASan/UBSan/TSan 全通过。不同机器的绝对值差异很大，建议自己也跑一遍对比。

---

## 已知限制与后续方向

- 仅支持 IPv4；`InetAddress` 未做 DNS 解析。
- 仅支持 Linux（`epoll`/`timerfd`/`eventfd`/`accept4`）；未实现 kqueue / IOCP 后端。
- `http_server` 是教学示例，不是完整 HTTP 实现（未支持 chunked、URL 解码、大文件、TLS）。
- 未实现空闲连接超时踢除、`SO_REUSEPORT` 默认开启、优雅重启（参考 muduo 的 `IdleFd`/`eventfd` 方案可扩展）。
- 可扩展方向：`TimerQueue` 改用 4-ary 堆、引入 `EventLoop` 级别的 `weak_ptr` 连接表、支持 `writev` 聚合写、接入 `io_uring` 后端。

## License

[MIT](LICENSE) © 2026 Islington-Rain · 学习笔记：[islingtonrain.online](https://islingtonrain.online)
