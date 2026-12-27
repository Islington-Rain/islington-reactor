#pragma once

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <sstream>
#include <string>
#include <sys/syscall.h>
#include <unistd.h>

// Lightweight header-only logger.
//
//   LOG_INFO << "accepted fd=" << fd;
//
// Runtime level is controlled by the REACTOR_LOG_LEVEL environment variable:
// trace | debug | info (default) | warn | error | fatal
namespace reactor {
namespace detail {

enum LogLevel {
  kLogTrace = 0,
  kLogDebug = 1,
  kLogInfo = 2,
  kLogWarn = 3,
  kLogError = 4,
  kLogFatal = 5,
};

inline int logLevel() {
  static const int level = []() {
    const char* env = std::getenv("REACTOR_LOG_LEVEL");
    if (env == nullptr) return static_cast<int>(kLogInfo);
    if (std::strcmp(env, "trace") == 0) return static_cast<int>(kLogTrace);
    if (std::strcmp(env, "debug") == 0) return static_cast<int>(kLogDebug);
    if (std::strcmp(env, "warn") == 0) return static_cast<int>(kLogWarn);
    if (std::strcmp(env, "error") == 0) return static_cast<int>(kLogError);
    if (std::strcmp(env, "fatal") == 0) return static_cast<int>(kLogFatal);
    return static_cast<int>(kLogInfo);
  }();
  return level;
}

inline const char* shortFileName(const char* path) {
  const char* slash = std::strrchr(path, '/');
  return slash != nullptr ? slash + 1 : path;
}

class LogMessage {
 public:
  LogMessage(int level, const char* file, int line)
      : level_(level), file_(file), line_(line) {}

  ~LogMessage() {
    const std::string message = stream_.str();

    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tmv;
    localtime_r(&ts.tv_sec, &tmv);
    char timeBuf[48];
    // tv_nsec / 1000 is in [0, 999999]; cast to int so the compiler can prove
    // that "%06d" cannot truncate into the 48-byte buffer.
    std::snprintf(timeBuf, sizeof timeBuf, "%04d-%02d-%02d %02d:%02d:%02d.%06d",
                  tmv.tm_year + 1900, tmv.tm_mon + 1, tmv.tm_mday, tmv.tm_hour,
                  tmv.tm_min, tmv.tm_sec, static_cast<int>(ts.tv_nsec / 1000));

    static const char* kNames[] = {"TRACE", "DEBUG", "INFO ", "WARN ", "ERROR", "FATAL"};
    const char* name = (level_ >= 0 && level_ <= kLogFatal) ? kNames[level_] : "?????";
    const long tid = static_cast<long>(::syscall(SYS_gettid));

    std::fprintf(stderr, "%s %s [%ld] %s:%d] %s%s", timeBuf, name, tid,
                 shortFileName(file_), line_, message.c_str(),
                 (!message.empty() && message.back() == '\n') ? "" : "\n");

    if (level_ == kLogFatal) {
      std::fflush(stderr);
      std::abort();
    }
  }

  std::ostringstream& stream() { return stream_; }

 private:
  int level_;
  const char* file_;
  int line_;
  std::ostringstream stream_;
};

inline bool shouldLog(int level) { return level >= logLevel(); }

}  // namespace detail
}  // namespace reactor

// The for-loop keeps the macro safe inside unbraced if/else statements and avoids
// constructing the LogMessage at all when the level is disabled.
#define REACTOR_LOG(level)                                              \
  for (bool reactor_log_enabled = reactor::detail::shouldLog(level);    \
       reactor_log_enabled; reactor_log_enabled = false)                \
    reactor::detail::LogMessage(level, __FILE__, __LINE__).stream()

#define LOG_TRACE REACTOR_LOG(reactor::detail::kLogTrace)
#define LOG_DEBUG REACTOR_LOG(reactor::detail::kLogDebug)
#define LOG_INFO REACTOR_LOG(reactor::detail::kLogInfo)
#define LOG_WARN REACTOR_LOG(reactor::detail::kLogWarn)
#define LOG_ERROR REACTOR_LOG(reactor::detail::kLogError)
#define LOG_FATAL REACTOR_LOG(reactor::detail::kLogFatal)
