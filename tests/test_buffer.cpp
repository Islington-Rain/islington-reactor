// Unit tests for reactor::Buffer.

#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <string>

#include "reactor/Buffer.h"

using namespace reactor;

static int g_failures = 0;

#define CHECK(cond)                                                              \
  do {                                                                           \
    if (!(cond)) {                                                               \
      std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, #cond); \
      ++g_failures;                                                              \
    }                                                                            \
  } while (0)

static void testAppendRetrieve() {
  Buffer buf;
  CHECK(buf.readableBytes() == 0);
  CHECK(buf.writableBytes() == Buffer::kInitialSize);
  CHECK(buf.prependableBytes() == Buffer::kCheapPrepend);

  buf.append("hello", 5);
  CHECK(buf.readableBytes() == 5);
  CHECK(std::string(buf.peek(), buf.readableBytes()) == "hello");

  buf.retrieve(2);
  CHECK(buf.readableBytes() == 3);
  CHECK(std::string(buf.peek(), buf.readableBytes()) == "llo");

  buf.append(" world");
  CHECK(buf.retrieveAllAsString() == "llo world");
  CHECK(buf.readableBytes() == 0);

  buf.append(std::string("abc"));
  CHECK(buf.retrieveAsString(2) == "ab");
  CHECK(buf.retrieveAllAsString() == "c");
}

static void testGrowAndCompact() {
  Buffer buf(16);
  // Force multiple growths and compactions.
  size_t discarded = 0;
  for (int i = 0; i < 2000; ++i) {
    buf.append("0123456789");
    if (i % 3 == 0) {
      buf.retrieve(4);
      discarded += 4;
    }
  }
  const std::string all = buf.retrieveAllAsString();
  CHECK(all.size() == 2000 * 10 - discarded);
  for (size_t i = 0; i < all.size(); ++i) {
    CHECK(all[i] == static_cast<char>('0' + ((i + discarded) % 10)));
  }
}

static void testWritePointer() {
  Buffer buf(8);
  buf.ensureWritableBytes(4);
  std::memcpy(buf.beginWrite(), "WXYZ", 4);
  buf.hasWritten(4);
  CHECK(std::string(buf.peek(), buf.readableBytes()) == "WXYZ");
  buf.unwrite(2);
  CHECK(std::string(buf.peek(), buf.readableBytes()) == "WX");
}

static void testRetrieveUntil() {
  Buffer buf;
  buf.append("key=value\r\nrest");
  static const char kCRLF[] = "\r\n";
  const char* crlf = std::search(buf.peek(), buf.beginWriteConst(), kCRLF, kCRLF + 2);
  CHECK(crlf != buf.beginWriteConst());
  buf.retrieveUntil(crlf + 2);
  CHECK(buf.retrieveAllAsString() == "rest");
}

static void testReadFd() {
  int fds[2];
  CHECK(::pipe(fds) == 0);

  std::string payload;
  for (int i = 0; i < 100000; ++i) {
    payload.push_back(static_cast<char>('a' + i % 26));
  }

  Buffer buf(64);
  size_t written = 0;
  std::string received;
  while (received.size() < payload.size()) {
    if (written < payload.size()) {
      const size_t chunk = std::min<size_t>(4096, payload.size() - written);
      const ssize_t w = ::write(fds[1], payload.data() + written, chunk);
      if (w > 0) written += static_cast<size_t>(w);
    }
    int savedErrno = 0;
    const ssize_t n = buf.readFd(fds[0], &savedErrno);
    if (n > 0) {
      received.append(buf.peek(), static_cast<size_t>(n));
      buf.retrieve(static_cast<size_t>(n));
    } else if (n == 0) {
      break;
    } else if (savedErrno != EINTR) {
      break;
    }
  }
  CHECK(received == payload);
  CHECK(buf.readableBytes() == 0);

  ::close(fds[0]);
  ::close(fds[1]);
}

int main() {
  testAppendRetrieve();
  testGrowAndCompact();
  testWritePointer();
  testRetrieveUntil();
  testReadFd();
  if (g_failures == 0) {
    std::printf("test_buffer: ALL PASSED\n");
    return 0;
  }
  std::printf("test_buffer: %d FAILURE(S)\n", g_failures);
  return 1;
}
