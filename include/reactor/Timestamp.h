#pragma once

#include <cstdint>
#include <ctime>

namespace reactor {

// Monotonic timestamp with microsecond resolution (CLOCK_MONOTONIC).
// Using a monotonic clock keeps timer arithmetic and latency measurements immune
// to wall-clock adjustments (NTP / manual clock changes).
class Timestamp {
 public:
  static const int kMicroSecondsPerSecond = 1000 * 1000;

  Timestamp() : microSecondsSinceEpoch_(0) {}

  explicit Timestamp(int64_t microSecondsSinceEpochArg)
      : microSecondsSinceEpoch_(microSecondsSinceEpochArg) {}

  static Timestamp now() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return Timestamp(static_cast<int64_t>(ts.tv_sec) * kMicroSecondsPerSecond +
                     ts.tv_nsec / 1000);
  }

  static Timestamp invalid() { return Timestamp(); }

  int64_t microSecondsSinceEpoch() const { return microSecondsSinceEpoch_; }

  double secondsSinceEpoch() const {
    return static_cast<double>(microSecondsSinceEpoch_) / kMicroSecondsPerSecond;
  }

  time_t seconds() const {
    return static_cast<time_t>(microSecondsSinceEpoch_ / kMicroSecondsPerSecond);
  }

  bool valid() const { return microSecondsSinceEpoch_ > 0; }

  Timestamp& operator+=(int64_t microSeconds) {
    microSecondsSinceEpoch_ += microSeconds;
    return *this;
  }

 private:
  int64_t microSecondsSinceEpoch_;
};

inline Timestamp operator+(Timestamp lhs, int64_t microSeconds) {
  lhs += microSeconds;
  return lhs;
}

inline Timestamp operator-(Timestamp lhs, int64_t microSeconds) {
  lhs += -microSeconds;
  return lhs;
}

// Returns high - low in microseconds.
inline int64_t timeDifference(Timestamp high, Timestamp low) {
  return high.microSecondsSinceEpoch() - low.microSecondsSinceEpoch();
}

inline bool operator<(Timestamp lhs, Timestamp rhs) {
  return lhs.microSecondsSinceEpoch() < rhs.microSecondsSinceEpoch();
}

inline bool operator>(Timestamp lhs, Timestamp rhs) { return rhs < lhs; }
inline bool operator<=(Timestamp lhs, Timestamp rhs) { return !(rhs < lhs); }
inline bool operator>=(Timestamp lhs, Timestamp rhs) { return !(lhs < rhs); }
inline bool operator==(Timestamp lhs, Timestamp rhs) {
  return lhs.microSecondsSinceEpoch() == rhs.microSecondsSinceEpoch();
}
inline bool operator!=(Timestamp lhs, Timestamp rhs) { return !(lhs == rhs); }

}  // namespace reactor
