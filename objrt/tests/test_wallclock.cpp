#include "objrt/runtime.h"

#include <chrono>
#include <cstdio>
#include <thread>

using namespace objrt;

static int checks = 0;
#define CHECK(cond)                                          \
  do {                                                       \
    ++checks;                                                \
    if (!(cond)) {                                           \
      std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__,     \
                   __LINE__, #cond);                         \
      std::abort();                                         \
    }                                                        \
  } while (0)

int main() {
  // Default policy must encode the agreed 60s grace window.
  Config defaults;
  CHECK(defaults.grace_ms == 60'000);

  // Wall-clock mode with a short grace keeps the test fast while exercising
  // the real steady_clock path (no virtual time).
  Config fast;
  fast.virtual_clock = false;
  fast.grace_ms = 100;
  ObjectRuntime rt(fast);

  Handle h = rt.create(64);
  RootId root = rt.addRoot();
  CHECK(rt.rootStore(root, h));
  CHECK(rt.close(h));

  for (int i = 0; i < 5; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    CHECK(rt.runReclaim() == 0);  // root still protects it
  }
  CHECK(rt.metrics().objects_freed == 0);

  CHECK(rt.rootClear(root));
  auto start = std::chrono::steady_clock::now();
  while (rt.metrics().objects_freed == 0) {
    rt.runReclaim();
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - start)
                       .count();
    CHECK(elapsed < 5'000);
  }
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - start)
                        .count();
  // Released no earlier than the configured grace (allowing scan granularity).
  CHECK(elapsed_ms >= 80);
  CHECK(rt.metrics().false_frees == 0);
  std::printf("test_wallclock: %d checks OK (released after ~%lld ms)\n",
              checks, static_cast<long long>(elapsed_ms));
  return 0;
}
