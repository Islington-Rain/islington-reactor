// TimerQueue demo: periodic tick + one-shot timers + cancelling a repeating timer.
//
// Usage: ./timer_server

#include <iostream>

#include "reactor/EventLoop.h"
#include "reactor/Log.h"
#include "reactor/TimerQueue.h"

using namespace reactor;

int main() {
  EventLoop loop;

  int ticks = 0;
  TimerId tickId = 0;

  // Repeating timer: runs every 300 ms, cancels itself after 3 ticks.
  tickId = loop.runEvery(0.3, [&] {
    ++ticks;
    std::cout << "[tick] " << ticks << "\n" << std::flush;
    if (ticks >= 3) {
      loop.cancel(tickId);
      std::cout << "[tick] cancelled itself\n" << std::flush;
    }
  });

  // One-shot timer: fires once after 1 second.
  loop.runAfter(1.0, [] { std::cout << "[once] one-shot fired at ~1.0s\n" << std::flush; });

  // One-shot timer: fires once after 1.2 seconds, then quits the loop.
  loop.runAfter(1.2, [&] {
    std::cout << "[quit] quitting loop at ~1.2s, ticks=" << ticks << "\n" << std::flush;
    loop.quit();
  });

  std::cout << "timer_server running for ~1.2s...\n" << std::flush;
  loop.loop();
  std::cout << "timer_server done. total ticks=" << ticks << "\n";
  return 0;
}
