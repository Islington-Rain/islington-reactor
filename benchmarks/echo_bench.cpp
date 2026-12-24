// echo_bench: a small ping-pong load generator for echo_server.
//
// Each worker thread owns a subset of connections and drives them with poll(2):
// every in-flight connection keeps one request outstanding, so the benchmark
// measures request/response latency and sustained throughput at a given
// concurrency level.
//
// Usage:
//   ./echo_bench [--host 127.0.0.1] [--port 8888] [--conns 100] [--threads 2]
//                [--size 64] [--seconds 5]

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

namespace {

struct Options {
  std::string host = "127.0.0.1";
  uint16_t port = 8888;
  int conns = 100;
  int threads = 2;
  int size = 64;
  double seconds = 5.0;
};

struct ThreadResult {
  std::vector<uint64_t> latenciesNs;
  uint64_t requests = 0;
  uint64_t errors = 0;
};

using Clock = std::chrono::steady_clock;

int64_t nowNs() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch())
      .count();
}

int connectTo(const std::string& host, uint16_t port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return -1;
  struct sockaddr_in addr;
  std::memset(&addr, 0, sizeof addr);
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
    ::close(fd);
    return -1;
  }
  if (::connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof addr) < 0) {
    ::close(fd);
    return -1;
  }
  int one = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  return fd;
}

bool sendAll(int fd, const char* data, size_t len) {
  size_t sent = 0;
  while (sent < len) {
    const ssize_t n = ::send(fd, data + sent, len - sent, MSG_NOSIGNAL);
    if (n > 0) {
      sent += static_cast<size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      return false;
    }
  }
  return true;
}

bool recvExact(int fd, char* buf, size_t len) {
  size_t got = 0;
  while (got < len) {
    const ssize_t n = ::recv(fd, buf + got, len - got, 0);
    if (n > 0) {
      got += static_cast<size_t>(n);
    } else if (n == 0) {
      return false;
    } else if (errno == EINTR) {
      continue;
    } else {
      return false;
    }
  }
  return true;
}

struct Worker {
  const Options* opt = nullptr;
  int connCount = 0;

  std::atomic<bool>* start = nullptr;
  std::atomic<int64_t>* deadlineNs = nullptr;
  std::atomic<int>* connected = nullptr;
  std::atomic<int>* ready = nullptr;
  ThreadResult result;

  static const size_t kMaxLatencySamples = 2000000;

  void run() {
    std::vector<int> fds;
    fds.reserve(connCount);
    for (int i = 0; i < connCount; ++i) {
      int fd = connectTo(opt->host, opt->port);
      if (fd >= 0) {
        fds.push_back(fd);
        connected->fetch_add(1, std::memory_order_relaxed);
      } else {
        result.errors++;
      }
    }
    ready->fetch_add(1, std::memory_order_release);
    if (fds.empty()) {
      return;
    }

    const size_t n = fds.size();
    std::string request(static_cast<size_t>(opt->size), 'x');
    std::vector<char> reply(static_cast<size_t>(opt->size));
    std::vector<uint64_t> sentAt(n, 0);
    std::vector<uint8_t> inFlight(n, 0);
    std::vector<struct pollfd> pfds(n);

    while (!start->load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    const int64_t deadline = deadlineNs->load(std::memory_order_relaxed);

    for (;;) {
      // Kick off a new request on every idle connection.
      for (size_t i = 0; i < n; ++i) {
        if (inFlight[i] || fds[i] < 0) continue;
        if (sendAll(fds[i], request.data(), request.size())) {
          sentAt[i] = nowNs();
          inFlight[i] = 1;
        } else {
          result.errors++;
          ::close(fds[i]);
          fds[i] = -1;
        }
      }

      // Wait for replies of all in-flight connections.
      size_t npfds = 0;
      for (size_t i = 0; i < n; ++i) {
        if (inFlight[i] && fds[i] >= 0) {
          pfds[npfds].fd = fds[i];
          pfds[npfds].events = POLLIN;
          pfds[npfds].revents = 0;
          ++npfds;
        }
      }
      if (npfds == 0) {
        break;
      }

      const int rc = ::poll(pfds.data(), npfds, 50);
      if (rc < 0 && errno != EINTR) {
        break;
      }
      if (rc > 0) {
        // Map pollfd entries back to connection indices.
        size_t p = 0;
        for (size_t i = 0; i < n && p < npfds; ++i) {
          if (!inFlight[i] || fds[i] < 0) continue;
          const short revents = pfds[p].revents;
          ++p;
          if (revents == 0) continue;
          if ((revents & POLLIN) && recvExact(fds[i], reply.data(), reply.size())) {
            const uint64_t latency = static_cast<uint64_t>(nowNs() - sentAt[i]);
            inFlight[i] = 0;
            result.requests++;
            if (result.latenciesNs.size() < kMaxLatencySamples) {
              result.latenciesNs.push_back(latency);
            }
          } else {
            result.errors++;
            inFlight[i] = 0;
            ::close(fds[i]);
            fds[i] = -1;
          }
        }
      }

      if (nowNs() >= deadline) {
        break;
      }
    }

    for (size_t i = 0; i < n; ++i) {
      if (fds[i] >= 0) ::close(fds[i]);
    }
  }
};

void printUsage(const char* prog) {
  std::printf(
      "Usage: %s [--host IP] [--port PORT] [--conns N] [--threads N] [--size BYTES] "
      "[--seconds SEC]\n",
      prog);
}

double percentile(const std::vector<uint64_t>& sorted, double p) {
  if (sorted.empty()) return 0.0;
  double idx = p * static_cast<double>(sorted.size() - 1);
  size_t lo = static_cast<size_t>(idx);
  size_t hi = std::min(lo + 1, sorted.size() - 1);
  double frac = idx - static_cast<double>(lo);
  return static_cast<double>(sorted[lo]) * (1.0 - frac) +
         static_cast<double>(sorted[hi]) * frac;
}

}  // namespace

int main(int argc, char* argv[]) {
  Options opt;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    auto next = [&]() -> const char* {
      if (i + 1 >= argc) {
        printUsage(argv[0]);
        std::exit(2);
      }
      return argv[++i];
    };
    if (arg == "--host") {
      opt.host = next();
    } else if (arg == "--port") {
      opt.port = static_cast<uint16_t>(std::atoi(next()));
    } else if (arg == "--conns") {
      opt.conns = std::atoi(next());
    } else if (arg == "--threads") {
      opt.threads = std::atoi(next());
    } else if (arg == "--size") {
      opt.size = std::atoi(next());
    } else if (arg == "--seconds") {
      opt.seconds = std::atof(next());
    } else if (arg == "--help" || arg == "-h") {
      printUsage(argv[0]);
      return 0;
    } else {
      std::fprintf(stderr, "unknown option: %s\n", arg.c_str());
      printUsage(argv[0]);
      return 2;
    }
  }
  if (opt.conns <= 0 || opt.threads <= 0 || opt.size <= 0 || opt.seconds <= 0.0) {
    std::fprintf(stderr, "invalid arguments\n");
    return 2;
  }

  std::atomic<bool> start{false};
  std::atomic<int64_t> deadlineNs{0};
  std::atomic<int> connected{0};
  std::atomic<int> ready{0};

  std::vector<Worker> workers(static_cast<size_t>(opt.threads));
  std::vector<std::thread> threads;
  threads.reserve(static_cast<size_t>(opt.threads));
  for (int t = 0; t < opt.threads; ++t) {
    Worker& w = workers[static_cast<size_t>(t)];
    w.opt = &opt;
    w.connCount = opt.conns / opt.threads + (t < opt.conns % opt.threads ? 1 : 0);
    w.start = &start;
    w.deadlineNs = &deadlineNs;
    w.connected = &connected;
    w.ready = &ready;
    threads.emplace_back([&w] { w.run(); });
  }

  // Wait until every worker has finished its connect phase.
  while (ready.load(std::memory_order_acquire) < opt.threads) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  if (connected.load() == 0) {
    std::fprintf(stderr, "failed to connect to %s:%u\n", opt.host.c_str(), opt.port);
    start.store(true);
    for (auto& th : threads) th.join();
    return 1;
  }

  const int64_t t0 = nowNs();
  deadlineNs.store(t0 + static_cast<int64_t>(opt.seconds * 1e9), std::memory_order_relaxed);
  const auto wallStart = Clock::now();
  start.store(true, std::memory_order_release);

  for (auto& th : threads) th.join();
  const double elapsed =
      std::chrono::duration_cast<std::chrono::duration<double>>(Clock::now() - wallStart).count();

  ThreadResult total;
  for (auto& w : workers) {
    total.requests += w.result.requests;
    total.errors += w.result.errors;
    total.latenciesNs.insert(total.latenciesNs.end(), w.result.latenciesNs.begin(),
                             w.result.latenciesNs.end());
  }
  std::sort(total.latenciesNs.begin(), total.latenciesNs.end());

  const double reqPerSec = static_cast<double>(total.requests) / elapsed;
  const double mbPerSec = reqPerSec * static_cast<double>(opt.size) / (1024.0 * 1024.0);

  std::printf("=== echo_bench ===\n");
  std::printf("target=%s:%u conns=%d threads=%d size=%dB duration=%.2fs\n", opt.host.c_str(),
              opt.port, opt.conns, opt.threads, opt.size, elapsed);
  std::printf("requests=%llu errors=%llu throughput=%.0f req/s %.2f MiB/s\n",
              static_cast<unsigned long long>(total.requests),
              static_cast<unsigned long long>(total.errors), reqPerSec, mbPerSec);
  if (!total.latenciesNs.empty()) {
    double sum = 0.0;
    for (uint64_t v : total.latenciesNs) sum += static_cast<double>(v);
    const double avgUs = sum / static_cast<double>(total.latenciesNs.size()) / 1000.0;
    std::printf("latency(us): avg=%.2f p50=%.2f p90=%.2f p99=%.2f p99.9=%.2f max=%.2f samples=%zu\n",
                avgUs, percentile(total.latenciesNs, 0.50) / 1000.0,
                percentile(total.latenciesNs, 0.90) / 1000.0,
                percentile(total.latenciesNs, 0.99) / 1000.0,
                percentile(total.latenciesNs, 0.999) / 1000.0,
                static_cast<double>(total.latenciesNs.back()) / 1000.0, total.latenciesNs.size());
  }
  return total.requests > 0 ? 0 : 1;
}
