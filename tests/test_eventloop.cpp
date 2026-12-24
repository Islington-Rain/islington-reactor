// Unit tests for EventLoop timers, cancellation and cross-thread tasks.

#include <chrono>
#include <cstdio>
#include <future>
#include <vector>

#include "reactor/EventLoop.h"
#include "reactor/EventLoopThread.h"
#include "reactor/TimerQueue.h"

using namespace reactor;

static int g_failures = 0;

#define CHECK(cond)                                                              \
  do {                                                                           \
    if (!(cond)) {                                                               \
      std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, #cond); \
      ++g_failures;                                                              \
    }                                                                            \
  } while (0)

static void testTimerOrderAndCancel() {
  EventLoop loop;
  std::vector<int> order;

  loop.runAfter(0.08, [&] { order.push_back(2); });
  TimerId toCancel = loop.runAfter(0.05, [&] { order.push_back(99); });
  loop.cancel(toCancel);
  loop.cancel(toCancel);  // cancelling twice must be harmless
  loop.runAfter(0.02, [&] { order.push_back(1); });
  loop.runAfter(0.15, [&] {
    order.push_back(3);
    loop.quit();
  });

  loop.loop();

  CHECK((order == std::vector<int>{1, 2, 3}));
}

static void testRepeatingTimerSelfCancel() {
  EventLoop loop;
  int ticks = 0;
  TimerId id = 0;
  id = loop.runEvery(0.02, [&] {
    ++ticks;
    if (ticks == 3) {
      loop.cancel(id);  // stop from inside its own callback
    }
  });
  loop.runAfter(0.25, [&] { loop.quit(); });

  loop.loop();

  CHECK(ticks == 3);
}

static void testCrossThreadQueueInLoop() {
  EventLoopThread thread;
  EventLoop* ioLoop = thread.startLoop();
  CHECK(ioLoop != nullptr);
  CHECK(ioLoop != EventLoop::getEventLoopOfCurrentThread());

  std::promise<bool> inLoopPromise;
  auto inLoopFuture = inLoopPromise.get_future();
  ioLoop->queueInLoop([&] {
    inLoopPromise.set_value(ioLoop->isInLoopThread() &&
                            EventLoop::getEventLoopOfCurrentThread() == ioLoop);
  });
  CHECK(inLoopFuture.get() == true);

  // Ordering of multiple queued tasks is FIFO.
  std::promise<int> sumPromise;
  auto sumFuture = sumPromise.get_future();
  int sum = 0;
  for (int i = 1; i <= 10; ++i) {
    ioLoop->queueInLoop([&sum, i] { sum += i; });
  }
  ioLoop->queueInLoop([&] { sumPromise.set_value(sum); });
  CHECK(sumFuture.get() == 55);
}

int main() {
  testTimerOrderAndCancel();
  testRepeatingTimerSelfCancel();
  testCrossThreadQueueInLoop();
  if (g_failures == 0) {
    std::printf("test_eventloop: ALL PASSED\n");
    return 0;
  }
  std::printf("test_eventloop: %d FAILURE(S)\n", g_failures);
  return 1;
}
