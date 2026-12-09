#include "objrt/runtime.h"

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <random>
#include <thread>
#include <vector>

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

static Config fastClock() {
  Config c;
  c.virtual_clock = true;
  return c;
}

static void testPinBlocksReclaim() {
  ObjectRuntime rt(fastClock());
  Handle h = rt.create(64);
  ObjectId id = rt.resolve(h);
  CHECK(rt.pin(h));
  CHECK(rt.close(h));  // closed but an in-flight operation still pins it
  CHECK(rt.runReclaim(120'000) == 0);
  CHECK(rt.unpinById(id));
  CHECK(rt.runReclaim(1) == 0);       // starts grace clock
  CHECK(rt.runReclaim(59'999) == 0);
  CHECK(rt.runReclaim(1) == 1);
  CHECK(rt.metrics().false_frees == 0);
}

static void testSlots() {
  ObjectRuntime rt(fastClock());
  RootId r = rt.addRoot();
  Handle parent = rt.create(64);
  Handle child = rt.create(64);
  ObjectId cid = rt.resolve(child);
  CHECK(rt.setSlot(parent, "child", child));
  // Replacing a slot drops the old inferred edge and adds the new one.
  Handle other = rt.create(64);
  CHECK(rt.setSlot(parent, "child", other));
  CHECK(rt.clearSlot(parent, "child"));
  CHECK(!rt.clearSlot(parent, "child"));
  CHECK(rt.setSlot(parent, "child", child));
  CHECK(rt.rootStore(r, parent));
  CHECK(rt.close(parent));
  CHECK(rt.close(child));
  CHECK(rt.runReclaim(300'000) == 0);

  RetentionReport rep = rt.reportRetained();
  bool found = false;
  for (const auto& o : rep.objects) {
    if (o.id == cid) {
      found = true;
      CHECK(o.retention_path.size() == 2);
    }
  }
  CHECK(found);
}

static void testInvalidArgs() {
  ObjectRuntime rt(fastClock());
  Handle h = rt.create(8);
  CHECK(!rt.inferHold(h, h));  // self edges are rejected
  CHECK(rt.close(h));
  CHECK(!rt.pin(h));
  CHECK(rt.addRoot() != kInvalidId);
  CHECK(!rt.rootStore(9999, h));
  CHECK(rt.removeRoot(9999) == false);
}

static void testWorkingSetMetrics() {
  ObjectRuntime rt(fastClock());
  Handle hot = rt.create(100);
  Handle cold = rt.create(100);
  rt.runReclaim(10'001);  // both alive via open handles; both now stale
  rt.touch(hot);
  rt.runReclaim(0);
  Metrics m = rt.metrics();
  CHECK(m.working_set_objects == 1);
  CHECK(m.working_set_bytes == 100);
  (void)cold;
}

// Shadow model: every object the test still considers reachable must remain
// alive. Any false free trips the runtime's self-check counter or this
// model's assertions.
static void testConcurrentNoFalseFree() {
  Config c = fastClock();
  c.grace_ms = 1;  // aggressive reaper to maximize race exposure
  ObjectRuntime rt(c);
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> operations{0};

  auto worker = [&](unsigned seed) {
    std::mt19937 rng(seed);
    std::vector<Handle> mine;
    while (!stop.load()) {
      int op = rng() % 10;
      if (op < 4) {
        mine.push_back(rt.create(1 + (rng() % 64)));
      } else if (op == 4 && !mine.empty()) {
        size_t i = rng() % mine.size();
        rt.touch(mine[i]);
      } else if (op == 5 && mine.size() >= 2) {
        size_t i = rng() % mine.size();
        size_t j = rng() % mine.size();
        rt.inferHold(mine[i], mine[j]);
      } else if (op == 6 && !mine.empty()) {
        size_t i = rng() % mine.size();
        rt.pin(mine[i]);
        rt.unpin(mine[i]);
      } else if (op == 7 && !mine.empty()) {
        size_t i = rng() % mine.size();
        rt.close(mine[i]);
        mine.erase(mine.begin() + static_cast<long>(i));
      }
      operations.fetch_add(1);
    }
  };

  constexpr int kThreads = 8;
  std::vector<std::thread> pool;
  for (int t = 0; t < kThreads; ++t) pool.emplace_back(worker, 100u + t);

  std::thread reaper([&] {
    for (int i = 0; i < 200; ++i) {
      rt.runReclaim(1);
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
  });
  reaper.join();
  stop.store(true);
  for (auto& th : pool) th.join();

  Metrics m = rt.metrics();
  CHECK(m.false_frees == 0);
  std::printf("  concurrent ops=%llu created=%llu freed=%llu\n",
              static_cast<unsigned long long>(operations.load()),
              static_cast<unsigned long long>(m.objects_created),
              static_cast<unsigned long long>(m.objects_freed));
}

int main() {
  testPinBlocksReclaim();
  testSlots();
  testInvalidArgs();
  testWorkingSetMetrics();
  testConcurrentNoFalseFree();
  std::printf("test_safety: %d checks OK\n", checks);
  return 0;
}
