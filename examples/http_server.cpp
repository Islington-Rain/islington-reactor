// Minimal HTTP/1.1 server built directly on TcpServer + Buffer.
//
// Supports: GET /, GET /hello, GET /stats, HEAD; HTTP/1.0 and HTTP/1.1
// keep-alive; Content-Length request bodies are skipped correctly; pipelined
// requests are handled in order.
//
// Usage: ./http_server [port] [io_threads]
//   curl -i http://127.0.0.1:8080/
//   curl -i http://127.0.0.1:8080/hello

#include <signal.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <sstream>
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
std::atomic<uint64_t> g_requests{0};

const char* kIndexHtml =
    "<!DOCTYPE html><html><head><meta charset=\"utf-8\"><title>islington-reactor</title></head>"
    "<body style=\"font-family:system-ui;max-width:680px;margin:48px auto;line-height:1.7\">"
    "<h1>islington-reactor</h1>"
    "<p>A small C++17 Reactor network library built on epoll (LT/ET) and poll.</p>"
    "<ul><li><a href=\"/hello\">/hello</a></li>"
    "<li><a href=\"/stats\">/stats</a></li></ul>"
    "<p>Learn more: <a href=\"https://islingtonrain.online\">islingtonrain.online</a></p>"
    "</body></html>";

void onSignal(int) {
  if (g_loop != nullptr) {
    g_loop->quit();
  }
}

std::string toLower(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return s;
}

// Finds "\r\n\r\n" in [data, data + len); returns pointer to it or nullptr.
const char* findHeaderEnd(const char* data, size_t len) {
  static const char kSep[] = "\r\n\r\n";
  const char* it = std::search(data, data + len, kSep, kSep + 4);
  return it == data + len ? nullptr : it;
}

// Case-insensitive search for a header line prefix, returns value start or npos.
size_t findHeaderValue(const std::string& lowerHeaders, const std::string& lowerName) {
  const std::string key = "\r\n" + lowerName + ":";
  size_t pos = lowerHeaders.find(key);
  if (pos == std::string::npos) {
    return std::string::npos;
  }
  pos += key.size();
  while (pos < lowerHeaders.size() && (lowerHeaders[pos] == ' ' || lowerHeaders[pos] == '\t')) {
    ++pos;
  }
  return pos;
}

std::string makeResponse(int status, const char* reason, const std::string& contentType,
                         const std::string& body, bool keepAlive, bool headOnly) {
  std::ostringstream oss;
  oss << "HTTP/1.1 " << status << " " << reason << "\r\n"
      << "Content-Type: " << contentType << "\r\n"
      << "Content-Length: " << body.size() << "\r\n"
      << "Connection: " << (keepAlive ? "keep-alive" : "close") << "\r\n"
      << "Server: islington-reactor\r\n"
      << "\r\n";
  if (!headOnly) {
    oss << body;
  }
  return oss.str();
}

void onMessage(const TcpConnectionPtr& conn, Buffer* buf, Timestamp) {
  // A single read may contain a partial request, one request, or several
  // pipelined requests: keep parsing until we need more bytes.
  for (;;) {
    const char* data = buf->peek();
    const size_t len = buf->readableBytes();
    const char* headerEnd = findHeaderEnd(data, len);
    if (headerEnd == nullptr) {
      if (len > 64 * 1024) {  // oversized request headers
        conn->send(makeResponse(431, "Request Header Fields Too Large", "text/plain",
                                "431 header too large\n", false, false));
        conn->shutdown();
      }
      break;
    }

    const size_t headerLen = static_cast<size_t>(headerEnd - data) + 4;
    const std::string headers(data, headerLen);
    const std::string lowerHeaders = toLower(headers);

    // Request line: METHOD SP TARGET SP VERSION CRLF
    std::istringstream iss(headers.substr(0, headers.find("\r\n")));
    std::string method, target, version;
    iss >> method >> target >> version;
    if (method.empty() || target.empty() || version.empty()) {
      conn->send(makeResponse(400, "Bad Request", "text/plain", "400 bad request\n", false, false));
      conn->shutdown();
      break;
    }

    size_t contentLength = 0;
    const size_t clPos = findHeaderValue(lowerHeaders, "content-length");
    if (clPos != std::string::npos) {
      contentLength = static_cast<size_t>(std::strtoull(lowerHeaders.c_str() + clPos, nullptr, 10));
    }
    if (contentLength > 1024 * 1024) {
      conn->send(makeResponse(413, "Payload Too Large", "text/plain", "413 too large\n", false, false));
      conn->shutdown();
      break;
    }
    if (len < headerLen + contentLength) {
      break;  // wait for the request body
    }

    // Consume this request (headers + body) from the input buffer.
    buf->retrieve(headerLen + contentLength);
    g_requests.fetch_add(1, std::memory_order_relaxed);

    bool keepAlive = (version == "HTTP/1.1");
    const size_t connPos = findHeaderValue(lowerHeaders, "connection");
    if (connPos != std::string::npos) {
      const std::string value = lowerHeaders.substr(connPos, lowerHeaders.find("\r\n", connPos) - connPos);
      if (value.find("close") != std::string::npos) {
        keepAlive = false;
      } else if (value.find("keep-alive") != std::string::npos) {
        keepAlive = true;
      }
    }

    const bool headOnly = (method == "HEAD");
    if (method != "GET" && method != "HEAD") {
      conn->send(makeResponse(405, "Method Not Allowed", "text/plain",
                              "405 method not allowed\n", keepAlive, false));
    } else if (target == "/" || target == "/index.html") {
      conn->send(makeResponse(200, "OK", "text/html; charset=utf-8", kIndexHtml, keepAlive, headOnly));
    } else if (target == "/hello") {
      conn->send(makeResponse(200, "OK", "text/plain; charset=utf-8", "hello from islington-reactor\n",
                              keepAlive, headOnly));
    } else if (target == "/stats") {
      const std::string body =
          "requests=" + std::to_string(g_requests.load(std::memory_order_relaxed)) + "\n";
      conn->send(makeResponse(200, "OK", "text/plain; charset=utf-8", body, keepAlive, headOnly));
    } else {
      conn->send(makeResponse(404, "Not Found", "text/plain", "404 not found\n", keepAlive, headOnly));
    }

    if (!keepAlive) {
      conn->shutdown();  // flush pending output, then half-close
      break;
    }
  }
}

}  // namespace

int main(int argc, char* argv[]) {
  uint16_t port = 8080;
  int ioThreads = 2;
  if (argc > 1) {
    port = static_cast<uint16_t>(std::atoi(argv[1]));
  }
  if (argc > 2) {
    ioThreads = std::atoi(argv[2]);
  }

  EventLoop loop;
  g_loop = &loop;

  InetAddress listenAddr(port);
  TcpServer server(&loop, listenAddr, "HttpServer");
  server.setThreadNum(ioThreads);
  server.setMessageCallback(onMessage);
  server.setConnectionCallback([](const TcpConnectionPtr& conn) {
    if (conn->connected()) {
      LOG_INFO << "HTTP connection UP   [" << conn->name() << "] from "
               << conn->peerAddress().toIpPort();
    } else {
      LOG_INFO << "HTTP connection DOWN [" << conn->name() << "]";
    }
  });

  ::signal(SIGPIPE, SIG_IGN);
  struct sigaction sa;
  ::memset(&sa, 0, sizeof sa);
  sa.sa_handler = onSignal;
  ::sigaction(SIGINT, &sa, nullptr);
  ::sigaction(SIGTERM, &sa, nullptr);

  server.start();
  std::cout << "http_server listening on http://" << listenAddr.toIpPort()
            << " with " << ioThreads << " IO thread(s). Ctrl-C to stop.\n"
            << std::flush;

  loop.loop();

  std::cout << "http_server stopped. requests=" << g_requests.load() << "\n";
  return 0;
}
