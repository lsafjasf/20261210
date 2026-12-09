#include "objrt/runtime.h"

#include <cassert>
#include <cstdio>
#include <string>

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
  c.grace_ms = 60'000;
  return c;
}

static void testHandleRecycling() {
  ObjectRuntime rt(fastClock());
  Handle h1 = rt.create(16);
  CHECK(rt.isAlive(h1));
  Handle stale = h1;
  CHECK(rt.close(h1));
  CHECK(!rt.isAlive(stale));
  CHECK(!rt.close(stale));
  CHECK(!rt.touch(stale));

  Handle h2 = rt.create(16);
  CHECK(!rt.isAlive(stale));  // old generation must not map to new object
  CHECK(rt.isAlive(h2));
  CHECK(rt.resolve(stale) == kInvalidId);
  CHECK(rt.resolve(h2) != kInvalidId);
  CHECK(rt.metrics().false_frees == 0);
}

static void testGraceWindow() {
  ObjectRuntime rt(fastClock());
  Handle h = rt.create(128);
  rt.close(h);
  // No retention: the first safe-point scan starts the 60s grace clock.
  CHECK(rt.runReclaim(1) == 0);
  CHECK(rt.metrics().reclaim_skipped_grace == 1);
  CHECK(rt.runReclaim(59'999) == 0);  // 59,999 ms continuously unreachable
  CHECK(rt.runReclaim(1) == 1);       // full grace window elapsed
  CHECK(rt.metrics().objects_freed == 1);
}

static void testRootRetentionAndRelease() {
  ObjectRuntime rt(fastClock());
  RootId r = rt.addRoot("cache");
  Handle h = rt.create(64);
  ObjectId id = rt.resolve(h);
  CHECK(rt.rootStore(r, h));
  CHECK(rt.close(h));

  // Even far past grace, the root keeps the object alive.
  CHECK(rt.runReclaim(120'000) == 0);
  CHECK(rt.metrics().objects_freed == 0);

  RetentionReport rep = rt.reportRetained();
  CHECK(rep.objects.size() == 1);
  CHECK(rep.objects[0].id == id);
  CHECK(rep.objects[0].from_root);

  CHECK(rt.rootClear(r));
  // The next scan marks it unreachable and starts the grace clock.
  CHECK(rt.runReclaim(10'000) == 0);
  CHECK(rt.runReclaim(49'999) == 0);
  CHECK(rt.runReclaim(10'001) == 1);  // >=60s continuously unreachable
}

static void testTransitiveInference() {
  ObjectRuntime rt(fastClock());
  RootId r = rt.addRoot();
  Handle a = rt.create(64);
  Handle b = rt.create(64);
  Handle c = rt.create(64);
  ObjectId cid = rt.resolve(c);
  CHECK(rt.inferHold(a, b));
  CHECK(rt.inferHold(b, c));
  CHECK(rt.rootStore(r, a));
  CHECK(rt.close(a));
  CHECK(rt.close(b));
  CHECK(rt.close(c));

  CHECK(rt.runReclaim(200'000) == 0);
  RetentionReport rep = rt.reportRetained();
  CHECK(rep.objects.size() == 3);
  RetainedObject* rc = nullptr;
  for (auto& o : rep.objects) {
    if (o.id == cid) rc = &o;
  }
  CHECK(rc != nullptr);
  CHECK(!rc->from_root);
  // Path runs root -> a -> b -> c.
  CHECK(rc->retention_path.size() == 3);
  CHECK(rc->retention_path.back() == cid);

  rt.removeRoot(r);
  CHECK(rt.runReclaim(1) == 0);       // marks all three unreachable
  CHECK(rt.runReclaim(59'999) == 0);
  CHECK(rt.runReclaim(1) == 3);       // full grace window
}

static void testEdgeDropResumesGrace() {
  ObjectRuntime rt(fastClock());
  RootId r = rt.addRoot();
  Handle a = rt.create(32);
  Handle b = rt.create(32);
  ObjectId aid = rt.resolve(a);
  ObjectId bid = rt.resolve(b);
  CHECK(rt.inferHold(a, b));
  CHECK(rt.rootStore(r, a));
  CHECK(rt.close(a));
  CHECK(rt.close(b));
  CHECK(rt.runReclaim(30'000) == 0);

  CHECK(rt.dropHoldById(aid, bid));
  // b is now unreachable; its grace clock starts fresh.
  CHECK(rt.runReclaim(1) == 0);       // marks b unreachable, starts clock
  CHECK(rt.runReclaim(59'999) == 0);
  CHECK(rt.runReclaim(1) == 1);       // full grace window -> released
}

int main() {
  testHandleRecycling();
  testGraceWindow();
  testRootRetentionAndRelease();
  testTransitiveInference();
  testEdgeDropResumesGrace();
  std::printf("test_lifecycle: %d checks OK\n", checks);
  return 0;
}
