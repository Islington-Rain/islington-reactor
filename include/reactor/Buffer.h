#pragma once

#include <sys/types.h>

#include <cstddef>
#include <string>
#include <vector>

#include "reactor/Noncopyable.h"

namespace reactor {

// A contiguous byte buffer used for per-connection input/output buffering.
//
// Layout of the underlying vector:
//
//   +-------------------+------------------+------------------+
//   | prependable bytes |  readable bytes  |  writable bytes  |
//   +-------------------+------------------+------------------+
//   ^                   ^                  ^                  ^
//   0            readerIndex_        writerIndex_          size()
//
// - retrieve() only moves readerIndex_ forward, no memory copy.
// - append() writes at writerIndex_, growing the vector via makeSpace().
// - readFd() uses readv() with a stack buffer to avoid an extra copy.
class Buffer : Noncopyable {
 public:
  static const size_t kCheapPrepend = 8;
  static const size_t kInitialSize = 1024;

  explicit Buffer(size_t initialSize = kInitialSize);

  void swap(Buffer& rhs);

  size_t readableBytes() const { return writerIndex_ - readerIndex_; }
  size_t writableBytes() const { return buffer_.size() - writerIndex_; }
  size_t prependableBytes() const { return readerIndex_; }

  // Pointer to the first readable byte.
  const char* peek() const { return begin() + readerIndex_; }

  const char* beginWriteConst() const { return begin() + writerIndex_; }
  char* beginWrite() { return begin() + writerIndex_; }

  char* begin() { return buffer_.data(); }
  const char* begin() const { return buffer_.data(); }

  void hasWritten(size_t len) { writerIndex_ += len; }
  void unwrite(size_t len) { writerIndex_ -= len; }

  void retrieve(size_t len);
  void retrieveUntil(const char* end);
  void retrieveAll();
  std::string retrieveAllAsString();
  std::string retrieveAsString(size_t len);

  void append(const std::string& str) { append(str.data(), str.size()); }
  void append(const void* data, size_t len);

  // Ensures at least len writable bytes; may move readable bytes to the front.
  void ensureWritableBytes(size_t len);

  // Reads from fd directly into this buffer (and a stack scratch area).
  // Returns bytes read; 0 means EOF; -1 means error with *savedErrno set.
  ssize_t readFd(int fd, int* savedErrno);

 private:
  void makeSpace(size_t len);

  std::vector<char> buffer_;
  size_t readerIndex_;
  size_t writerIndex_;
};

}  // namespace reactor
