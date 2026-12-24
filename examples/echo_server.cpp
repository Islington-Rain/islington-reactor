// Echo server built on islington-reactor.
//
// Usage: ./echo_server [port] [io_threads]
//   port        listen port (default 8888)
//   io_threads  number of IO EventLoop threads (default 4, 0 = run in base loop)
//
// Try it:
//   nc 127.0.0.1 8888
//   ./echo_bench --port 8888 --conns 100 --threads 2 --seconds 3

#include <signal.h>

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>

#include "reactor/Buffer.h"
#include "reactor/EventLoop.h"
#include "reactor/InetAddress.h"
#include "reactor/Log.h"
#include "reactor/TcpConnection.h"
#include "reactor/TcpServer.h"

using namespace reactor;

namespace {

EventLoop* g_loop = nullptr;
std::atomic<uint64_t> g_receivedMessages{0};
std::atomic<uint64_t> g_receivedBytes{0};

void onSignal(int) {
  // quit() only sets an atomic flag and writes 8 bytes to the wakeup eventfd,
  // both safe enough for a signal handler. For production use signalfd.
  if (g_loop != nullptr) {
    g_loop->quit();
  }
}

}  // namespace

int main(int argc, char* argv[]) {
  uint16_t port = 8888;
  int ioThreads = 4;
  if (argc > 1) {
    port = static_cast<uint16_t>(std::atoi(argv[1]));
  }
  if (argc > 2) {
    ioThreads = std::atoi(argv[2]);
  }

  EventLoop loop;
  g_loop = &loop;

  InetAddress listenAddr(port);
  TcpServer server(&loop, listenAddr, "EchoServer");
  server.setThreadNum(ioThreads);

  server.setConnectionCallback([](const TcpConnectionPtr& conn) {
    if (conn->connected()) {
      LOG_INFO << "connection UP   [" << conn->name() << "] " << conn->peerAddress().toIpPort();
    } else {
      LOG_INFO << "connection DOWN [" << conn->name() << "]";
    }
  });

  server.setMessageCallback([](const TcpConnectionPtr& conn, Buffer* buf, Timestamp) {
    const size_t n = buf->readableBytes();
    g_receivedMessages.fetch_add(1, std::memory_order_relaxed);
    g_receivedBytes.fetch_add(n, std::memory_order_relaxed);
    // echo everything readable back to the peer
    conn->send(buf->peek(), n);
    buf->retrieveAll();
  });

  // SIGPIPE is ignored: writing to a closed socket then returns EPIPE instead of
  // killing the process. TcpConnection handles the error and closes the conn.
  ::signal(SIGPIPE, SIG_IGN);
  struct sigaction sa;
  ::memset(&sa, 0, sizeof sa);
  sa.sa_handler = onSignal;
  ::sigaction(SIGINT, &sa, nullptr);
  ::sigaction(SIGTERM, &sa, nullptr);

  server.start();
  std::cout << "echo_server listening on " << listenAddr.toIpPort()
            << " with " << ioThreads << " IO thread(s). Ctrl-C to stop.\n"
            << std::flush;

  loop.loop();

  std::cout << "echo_server stopped. messages=" << g_receivedMessages.load()
            << " bytes=" << g_receivedBytes.load() << "\n";
  return 0;
}
