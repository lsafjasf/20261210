#include "objrt/runtime.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <random>
#include <string>
#include <unistd.h>
#include <vector>

using namespace objrt;

static uint64_t rssMb() {
  std::ifstream statm("/proc/self/statm");
  long size = 0, resident = 0;
  statm >> size >> resident;
  long page = sysconf(_SC_PAGESIZE);
  return static_cast<uint64_t>(resident) * page / (1024 * 1024);
}

struct Percentiles {
  double p50_ms = 0;
  double p99_ms = 0;
  double max_ms = 0;
};

static Percentiles percentiles(std::vector<double> samples) {
  std::sort(samples.begin(), samples.end());
  auto at = [&](double q) {
    size_t idx = std::min(samples.size() - 1,
                          static_cast<size_t>(q * samples.size()));
    return samples[idx];
  };
  return {at(0.50), at(0.99), samples.back()};
}

int main() {
  Config cfg;
  cfg.virtual_clock = true;
  cfg.grace_ms = 60'000;       // SLO: 60s delayed cleanup is acceptable
  cfg.working_set_ms = 5'000;
  ObjectRuntime rt(cfg);
  std::mt19937 rng(20261210);

  const size_t kBaseline = 20'000;
  const size_t kPayload = 256;
  std::vector<Handle> retained;
  retained.reserve(kBaseline);
  for (size_t i = 0; i < kBaseline; ++i) {
    Handle h = rt.create(kPayload);
    retained.push_back(h);
  }
  rt.runReclaim(0);
  size_t baseline_bytes = rt.metrics().live_payload_bytes;
  uint64_t peak_rss = rssMb();

  // ---- phase 1: 24h churn, simulated in 30s safe-point ticks -------------
  const uint64_t kTickMs = 30'000;
  const uint64_t kTicks = (24ULL * 60 * 60 * 1000) / kTickMs;  // 2880
  const size_t kChurnPerTick = 100;
  std::vector<double> reclaim_lat;
  reclaim_lat.reserve(static_cast<size_t>(kTicks));
  struct PendingEdge {
    ObjectId holder;
    ObjectId held;
    uint64_t release_tick;
  };
  std::vector<PendingEdge> pending;
  for (uint64_t tick = 0; tick < kTicks; ++tick) {
    // Release temporary inferred holds whose simulated lifetime elapsed.
    for (auto it = pending.begin(); it != pending.end();) {
      if (it->release_tick <= tick) {
        rt.dropHoldById(it->holder, it->held);
        it = pending.erase(it);
      } else {
        ++it;
      }
    }
    for (size_t i = 0; i < kChurnPerTick; ++i) {
      Handle ephemeral = rt.create(kPayload);
      if ((rng() & 7u) == 0) {
        // Some garbage is retained briefly by an inferred edge, exercising
        // the holding-inference path, then released within a few ticks.
        Handle holder = retained[rng() % retained.size()];
        rt.inferHold(holder, ephemeral);
        pending.push_back(PendingEdge{rt.resolve(holder),
                                      rt.resolve(ephemeral),
                                      tick + 2 + (rng() % 4)});
      }
      rt.close(ephemeral);
    }
    auto r0 = std::chrono::steady_clock::now();
    size_t released = rt.runReclaim(kTickMs);
    auto r1 = std::chrono::steady_clock::now();
    reclaim_lat.push_back(
        std::chrono::duration<double, std::milli>(r1 - r0).count());
    (void)released;
    peak_rss = std::max(peak_rss, rssMb());
  }

  // Shadow verification: every handle the benchmark still holds is alive.
  uint64_t false_frees = 0;
  for (Handle h : retained) {
    if (!rt.isAlive(h)) ++false_frees;
  }
  Metrics end = rt.metrics();
  double growth =
      100.0 * static_cast<double>(end.live_payload_bytes) / baseline_bytes -
      100.0;

  // ---- phase 2: API latency ---------------------------------------------
  const size_t kLatencySamples = 200'000;
  std::vector<double> lat;
  lat.reserve(kLatencySamples);
  for (size_t i = 0; i < kLatencySamples; ++i) {
    auto t0 = std::chrono::steady_clock::now();
    Handle h = rt.create(64);
    rt.touch(h);
    rt.inferHold(retained[i % retained.size()], h);
    rt.dropHold(retained[i % retained.size()], h);
    rt.close(h);
    auto t1 = std::chrono::steady_clock::now();
    lat.push_back(std::chrono::duration<double, std::milli>(t1 - t0).count());
  }
  rt.runReclaim(120'000);  // drain phase-2 garbage
  Percentiles p = percentiles(std::move(lat));
  Percentiles rp = percentiles(std::move(reclaim_lat));
  peak_rss = std::max(peak_rss, rssMb());

  bool growth_ok = growth < 10.0;
  bool latency_ok = p.p99_ms <= 200.0;
  bool rss_ok = peak_rss <= 512;
  bool safety_ok = false_frees == 0 && end.false_frees == 0;

  std::printf("=== Object Runtime SLO Benchmark ===\n");
  std::printf("simulated window      : 24h (%llu ticks x 30s)\n",
              static_cast<unsigned long long>(kTicks));
  std::printf("objects created       : %llu\n",
              static_cast<unsigned long long>(end.objects_created));
  std::printf("objects freed         : %llu\n",
              static_cast<unsigned long long>(end.objects_freed));
  std::printf("live objects          : %llu (baseline %zu)\n",
              static_cast<unsigned long long>(end.live_objects), kBaseline);
  std::printf("payload growth        : %.3f%%  SLO <10%%        : %s\n",
              growth, growth_ok ? "PASS" : "FAIL");
  std::printf("latency p50/p99/max   : %.4f / %.4f / %.4f ms  SLO p99<=200ms: %s\n",
              p.p50_ms, p.p99_ms, p.max_ms, latency_ok ? "PASS" : "FAIL");
  std::printf("reclaim p50/p99/max   : %.4f / %.4f / %.4f ms (working-set scans)\n",
              rp.p50_ms, rp.p99_ms, rp.max_ms);
  std::printf("peak RSS              : %llu MB  SLO <=512MB     : %s\n",
              static_cast<unsigned long long>(peak_rss),
              rss_ok ? "PASS" : "FAIL");
  std::printf("false frees           : shadow=%llu internal=%llu  zero: %s\n",
              static_cast<unsigned long long>(false_frees),
              static_cast<unsigned long long>(end.false_frees),
              safety_ok ? "PASS" : "FAIL");
  bool all = growth_ok && latency_ok && rss_ok && safety_ok;
  std::printf("OVERALL               : %s\n", all ? "PASS" : "FAIL");
  return all ? 0 : 1;
}
