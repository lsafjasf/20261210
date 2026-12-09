#pragma once

#include <cstddef>
#include <cstdint>
#include <chrono>
#include <deque>
#include <functional>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace objrt {

using ObjectId = uint64_t;
using RootId = uint64_t;

constexpr ObjectId kInvalidId = 0;

// Tunable policy. Defaults encode the SLO: unreachable objects are released
// only after they have stayed unreachable for 60 seconds.
struct Config {
  // Continuous unreachable window before an object is eligible for release.
  uint64_t grace_ms = 60'000;
  // Objects not touched within this window are considered outside the active
  // working set (used for reporting only; release is still grace-gated).
  uint64_t working_set_ms = 5'000;
  // When true, runReclaim() advances a virtual clock instead of reading the
  // wall clock, so 24h workloads can be simulated deterministically.
  bool virtual_clock = false;
};

// A RetainedObject describes an object whose handle was closed but which is
// still kept alive (directly reachable from a root, or transitively held).
struct RetainedObject {
  ObjectId id;
  // First clock at which the object was observed as handle-closed.
  uint64_t retained_since_ms;
  // Best-effort chain of ids from a root to this object.
  std::vector<ObjectId> retention_path;
  // True when a root directly references this object.
  bool from_root = false;
};

// Aggregated diagnostics, useful for locating leaked-but-retained objects.
struct RetentionReport {
  std::vector<RetainedObject> objects;
  uint64_t generated_at_ms = 0;
};

struct Metrics {
  uint64_t objects_created = 0;
  uint64_t objects_freed = 0;
  uint64_t handles_open = 0;
  uint64_t handles_closed = 0;
  uint64_t reclaims = 0;
  uint64_t reclaim_candidates = 0;
  uint64_t reclaim_skipped_grace = 0;
  uint64_t false_frees = 0;  // incremented only by debug self-checks
  uint64_t live_objects = 0;
  size_t live_payload_bytes = 0;
  size_t peak_payload_bytes = 0;
  uint64_t working_set_objects = 0;
  uint64_t working_set_bytes = 0;
};

// Handle is an opaque, recyclable reference. An id may be reused after the
// underlying object is freed; stale handles fail validation rather than
// touching the new occupant.
struct Handle {
  uint64_t slot = 0;
  uint64_t generation = 0;
  bool valid() const { return generation != 0; }
};

}  // namespace objrt

namespace objrt {

// ObjectRuntime provides:
//   1. Handle-based object lifecycle with generation-checked safe handles.
//   2. Retained/holding relation inference (roots + inferred edges, BFS).
//   3. Working-set tracking and grace-delayed, safety-gated reclamation.
//
// Thread safety: all public operations are serialized by an internal mutex.
class ObjectRuntime {
 public:
  explicit ObjectRuntime(Config config = {});
  ~ObjectRuntime();

  ObjectRuntime(const ObjectRuntime&) = delete;
  ObjectRuntime& operator=(const ObjectRuntime&) = delete;

  // ---- object / handle lifecycle ---------------------------------------
  Handle create(size_t payload_bytes = 0);
  bool close(Handle handle);
  bool isAlive(Handle handle) const;
  // Touch marks the object as part of the active working set.
  bool touch(Handle handle);
  // Direct id lookup for inferred-edge registration; returns kInvalidId if
  // the handle is stale.
  ObjectId resolve(Handle handle) const;

  // ---- explicit roots (deterministic liveness anchors) -----------------
  RootId addRoot(std::string name = "");
  bool removeRoot(RootId root);
  bool rootStore(RootId root, Handle handle);
  bool rootClear(RootId root);

  // ---- inferred holding relations --------------------------------------
  // Records that `holder` keeps `held` alive (an inferred edge).
  bool inferHold(Handle holder, Handle held);
  bool inferHoldById(ObjectId holder, ObjectId held);
  bool dropHold(Handle holder, Handle held);
  bool dropHoldById(ObjectId holder, ObjectId held);

  // ---- container slots, also modeled as holding edges ------------------
  bool setSlot(Handle container, std::string slot, Handle child);
  bool clearSlot(Handle container, const std::string& slot);

  // ---- safety pins (in-progress operations) ----------------------------
  // A pin keeps an object unconditionally alive while held.
  bool pin(Handle handle);
  bool unpin(Handle handle);
  bool pinById(ObjectId id);
  bool unpinById(ObjectId id);

  // ---- reclamation ------------------------------------------------------
  // Safe point to run the reaper. In virtual-clock mode, advance_ms moves
  // simulated time; otherwise the wall clock is used and advance_ms is
  // ignored. Returns the number of objects released on this call.
  size_t runReclaim(uint64_t advance_ms = 0);

  // ---- diagnostics ------------------------------------------------------
  RetentionReport reportRetained() const;
  Metrics metrics() const;
  uint64_t nowMs() const;
  void advanceClock(uint64_t ms);

 private:
  struct Object;
  struct HandleSlot;
  struct Root;

  const Object* find(ObjectId id) const;
  Object* find(ObjectId id);
  HandleSlot* slotOf(Handle handle);
  const HandleSlot* slotOf(Handle handle) const;
  bool reachableLive(std::unordered_set<ObjectId>* live,
                     std::unordered_map<ObjectId, ObjectId>* parent) const;
  void releaseObject(ObjectId id);
  void eraseOutEdge(ObjectId holder, ObjectId held);
  void eraseIncoming(ObjectId held);
  uint64_t clockNow() const;

  Config cfg_;
  mutable std::mutex mu_;
  uint64_t virtual_now_ = 0;
  std::chrono::steady_clock::time_point wall_epoch_;
  ObjectId next_obj_id_ = 1;
  uint64_t next_handle_gen_ = 1;
  RootId next_root_id_ = 1;

  std::unordered_map<ObjectId, Object> objects_;
  std::deque<HandleSlot> handle_slots_;
  std::vector<size_t> free_handle_slots_;
  std::unordered_map<RootId, Root> roots_;
  Metrics m_;
};

}  // namespace objrt
