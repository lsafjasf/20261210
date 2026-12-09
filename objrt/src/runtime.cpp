#include "objrt/runtime.h"

#include <algorithm>
#include <chrono>
#include <queue>

namespace objrt {

struct ObjectRuntime::Object {
  ObjectId id = kInvalidId;
  size_t payload_bytes = 0;
  void* payload = nullptr;
  uint64_t created_at = 0;
  uint64_t last_touch = 0;
  uint64_t closed_at = 0;
  uint64_t first_unreachable_at = 0;
  bool handle_open = false;
  size_t handle_slot = 0;
  uint32_t pin_count = 0;
  // holder id -> reference count (inferred edges + container slots)
  std::unordered_map<ObjectId, uint32_t> in_refs;
  // held id -> reference count
  std::unordered_map<ObjectId, uint32_t> out_refs;
  // slot name -> held id (also counted in out_refs)
  std::unordered_map<std::string, ObjectId> slots;
};

struct ObjectRuntime::HandleSlot {
  uint64_t generation = 0;
  ObjectId object = kInvalidId;
};

struct ObjectRuntime::Root {
  RootId id = kInvalidId;
  std::string name;
  ObjectId target = kInvalidId;
};

ObjectRuntime::ObjectRuntime(Config config)
    : cfg_(config),
      wall_epoch_(std::chrono::steady_clock::now()) {}

ObjectRuntime::~ObjectRuntime() {
  for (auto& [id, obj] : objects_) {
    ::operator delete(obj.payload);
  }
}

uint64_t ObjectRuntime::clockNow() const {
  if (cfg_.virtual_clock) return virtual_now_;
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - wall_epoch_)
          .count());
}

uint64_t ObjectRuntime::nowMs() const {
  std::lock_guard<std::mutex> lock(mu_);
  return clockNow();
}

void ObjectRuntime::advanceClock(uint64_t ms) {
  std::lock_guard<std::mutex> lock(mu_);
  virtual_now_ += ms;
}

ObjectRuntime::Object* ObjectRuntime::find(ObjectId id) {
  auto it = objects_.find(id);
  return it == objects_.end() ? nullptr : &it->second;
}

const ObjectRuntime::Object* ObjectRuntime::find(ObjectId id) const {
  auto it = objects_.find(id);
  return it == objects_.end() ? nullptr : &it->second;
}

ObjectRuntime::HandleSlot* ObjectRuntime::slotOf(Handle handle) {
  if (handle.slot >= handle_slots_.size()) return nullptr;
  HandleSlot* s = &handle_slots_[handle.slot];
  if (s->generation != handle.generation || s->object == kInvalidId)
    return nullptr;
  return s;
}

const ObjectRuntime::HandleSlot* ObjectRuntime::slotOf(Handle handle) const {
  if (handle.slot >= handle_slots_.size()) return nullptr;
  const HandleSlot* s = &handle_slots_[handle.slot];
  if (s->generation != handle.generation || s->object == kInvalidId)
    return nullptr;
  return s;
}

Handle ObjectRuntime::create(size_t payload_bytes) {
  std::lock_guard<std::mutex> lock(mu_);
  uint64_t now = clockNow();
  ObjectId id = next_obj_id_++;
  Object obj;
  obj.id = id;
  obj.payload_bytes = payload_bytes;
  obj.created_at = now;
  obj.last_touch = now;
  obj.handle_open = true;
  if (payload_bytes > 0) {
    obj.payload = ::operator new(payload_bytes);
  }

  size_t slot_idx;
  if (!free_handle_slots_.empty()) {
    slot_idx = free_handle_slots_.back();
    free_handle_slots_.pop_back();
  } else {
    slot_idx = handle_slots_.size();
    handle_slots_.emplace_back();
  }
  HandleSlot& slot = handle_slots_[slot_idx];
  slot.generation = next_handle_gen_++;
  slot.object = id;
  obj.handle_slot = slot_idx;

  objects_.emplace(id, std::move(obj));
  ++m_.objects_created;
  ++m_.handles_open;
  m_.live_objects = objects_.size();
  m_.live_payload_bytes += payload_bytes;
  m_.peak_payload_bytes =
      std::max(m_.peak_payload_bytes, m_.live_payload_bytes);
  return Handle{slot_idx, slot.generation};
}

bool ObjectRuntime::close(Handle handle) {
  std::lock_guard<std::mutex> lock(mu_);
  HandleSlot* slot = slotOf(handle);
  if (!slot) return false;
  Object* obj = find(slot->object);
  if (!obj || !obj->handle_open) return false;
  obj->handle_open = false;
  const uint64_t now = clockNow();
  obj->closed_at = now;
  // The grace clock starts on the first safe-point scan that observes the
  // object as unreachable, not at close time: while a root or inferred edge
  // still keeps it reachable the reaper must never count down.
  slot->object = kInvalidId;
  slot->generation = next_handle_gen_++;  // invalidate every stale copy
  free_handle_slots_.push_back(handle.slot);
  ++m_.handles_closed;
  return true;
}

bool ObjectRuntime::isAlive(Handle handle) const {
  std::lock_guard<std::mutex> lock(mu_);
  const HandleSlot* slot = slotOf(handle);
  return slot != nullptr && find(slot->object) != nullptr;
}

bool ObjectRuntime::touch(Handle handle) {
  std::lock_guard<std::mutex> lock(mu_);
  HandleSlot* slot = slotOf(handle);
  if (!slot) return false;
  Object* obj = find(slot->object);
  if (!obj) return false;
  obj->last_touch = clockNow();
  return true;
}

ObjectId ObjectRuntime::resolve(Handle handle) const {
  std::lock_guard<std::mutex> lock(mu_);
  const HandleSlot* slot = slotOf(handle);
  return slot ? slot->object : kInvalidId;
}

}  // namespace objrt

namespace objrt {

void ObjectRuntime::eraseOutEdge(ObjectId holder, ObjectId held) {
  Object* a = find(holder);
  Object* b = find(held);
  if (!a || !b) return;
  auto oit = a->out_refs.find(held);
  if (oit != a->out_refs.end()) {
    if (--oit->second == 0) a->out_refs.erase(oit);
  }
  auto iit = b->in_refs.find(holder);
  if (iit != b->in_refs.end()) {
    if (--iit->second == 0) b->in_refs.erase(iit);
  }
}

void ObjectRuntime::releaseObject(ObjectId id) {
  auto it = objects_.find(id);
  if (it == objects_.end()) return;
  Object& obj = it->second;

  for (const auto& [holder, count] : obj.in_refs) {
    Object* h = find(holder);
    if (!h) continue;
    auto e = h->out_refs.find(id);
    if (e != h->out_refs.end()) {
      e->second -= count;
      if (e->second == 0) h->out_refs.erase(e);
    }
    for (auto sit = h->slots.begin(); sit != h->slots.end();) {
      sit = (sit->second == id) ? h->slots.erase(sit) : std::next(sit);
    }
  }
  for (const auto& [held, count] : obj.out_refs) {
    Object* t = find(held);
    if (!t) continue;
    auto e = t->in_refs.find(id);
    if (e != t->in_refs.end()) {
      e->second -= count;
      if (e->second == 0) t->in_refs.erase(e);
    }
  }

  ::operator delete(obj.payload);
  m_.live_payload_bytes -= obj.payload_bytes;
  objects_.erase(it);
  ++m_.objects_freed;
}

bool ObjectRuntime::reachableLive(
    std::unordered_set<ObjectId>* live,
    std::unordered_map<ObjectId, ObjectId>* parent) const {
  std::queue<ObjectId> q;
  auto seed = [&](ObjectId id) {
    if (id == kInvalidId || !find(id)) return;
    if (live->insert(id).second) q.push(id);
  };
  for (const auto& [rid, root] : roots_) seed(root.target);
  for (const auto& [id, obj] : objects_) {
    if (obj.handle_open || obj.pin_count > 0) seed(id);
  }
  while (!q.empty()) {
    ObjectId cur = q.front();
    q.pop();
    const Object* o = find(cur);
    if (!o) continue;
    for (const auto& [next, count] : o->out_refs) {
      if (live->insert(next).second) {
        if (parent) parent->emplace(next, cur);
        q.push(next);
      }
    }
  }
  return true;
}

size_t ObjectRuntime::runReclaim(uint64_t advance_ms) {
  std::lock_guard<std::mutex> lock(mu_);
  if (cfg_.virtual_clock) virtual_now_ += advance_ms;
  const uint64_t now = clockNow();

  std::unordered_set<ObjectId> live;
  reachableLive(&live, nullptr);

  std::vector<ObjectId> to_release;
  size_t unreachable = 0;
  for (auto& [id, obj] : objects_) {
    if (live.count(id)) {
      // Reachable again: cancel any pending grace countdown.
      obj.first_unreachable_at = 0;
      continue;
    }
    ++unreachable;
    if (obj.first_unreachable_at == 0) {
      // Became unreachable for the first time on this scan.
      obj.first_unreachable_at = now;
    }
    if (obj.first_unreachable_at + cfg_.grace_ms <= now) {
      to_release.push_back(id);
    } else {
      ++m_.reclaim_skipped_grace;
    }
  }
  ++m_.reclaims;
  m_.reclaim_candidates += unreachable;

  size_t released = 0;
  for (ObjectId id : to_release) {
    auto it = objects_.find(id);
    if (it == objects_.end()) continue;
    const Object& o = it->second;
    // Defense in depth: the BFS result already excludes live objects, but
    // re-check every liveness source before touching memory.
    if (o.handle_open || o.pin_count > 0) {
      ++m_.false_frees;
      continue;
    }
    bool rooted = false;
    for (const auto& [rid, r] : roots_) {
      if (r.target == id) rooted = true;
    }
    if (rooted) {
      ++m_.false_frees;
      continue;
    }
    releaseObject(id);
    ++released;
  }

  m_.live_objects = objects_.size();
  uint64_t ws_objects = 0;
  size_t ws_bytes = 0;
  for (const auto& [id, o] : objects_) {
    if (now - o.last_touch <= cfg_.working_set_ms) {
      ++ws_objects;
      ws_bytes += o.payload_bytes;
    }
  }
  m_.working_set_objects = ws_objects;
  m_.working_set_bytes = ws_bytes;
  return released;
}

RetentionReport ObjectRuntime::reportRetained() const {
  std::lock_guard<std::mutex> lock(mu_);
  RetentionReport rep;
  rep.generated_at_ms = clockNow();

  std::unordered_set<ObjectId> live;
  std::unordered_map<ObjectId, ObjectId> parent;
  reachableLive(&live, &parent);

  for (const auto& [id, obj] : objects_) {
    if (obj.handle_open || !live.count(id)) continue;
    RetainedObject ro;
    ro.id = id;
    ro.retained_since_ms = obj.closed_at;
    for (const auto& [rid, r] : roots_) {
      if (r.target == id) ro.from_root = true;
    }
    std::vector<ObjectId> chain;
    ObjectId cur = id;
    for (int guard = 0; guard < 1'000'000; ++guard) {
      chain.push_back(cur);
      auto pit = parent.find(cur);
      if (pit == parent.end()) break;
      cur = pit->second;
    }
    std::reverse(chain.begin(), chain.end());
    ro.retention_path = std::move(chain);
    rep.objects.push_back(std::move(ro));
  }
  std::sort(rep.objects.begin(), rep.objects.end(),
            [](const RetainedObject& a, const RetainedObject& b) {
              return a.id < b.id;
            });
  return rep;
}

Metrics ObjectRuntime::metrics() const {
  std::lock_guard<std::mutex> lock(mu_);
  Metrics snapshot = m_;
  snapshot.live_objects = objects_.size();
  return snapshot;
}

}  // namespace objrt

namespace objrt {

RootId ObjectRuntime::addRoot(std::string name) {
  std::lock_guard<std::mutex> lock(mu_);
  RootId id = next_root_id_++;
  Root r;
  r.id = id;
  r.name = std::move(name);
  roots_.emplace(id, std::move(r));
  return id;
}

bool ObjectRuntime::removeRoot(RootId root) {
  std::lock_guard<std::mutex> lock(mu_);
  return roots_.erase(root) > 0;
}

bool ObjectRuntime::rootStore(RootId root, Handle handle) {
  std::lock_guard<std::mutex> lock(mu_);
  auto rit = roots_.find(root);
  if (rit == roots_.end()) return false;
  HandleSlot* slot = slotOf(handle);
  if (!slot) return false;
  if (!find(slot->object)) return false;
  rit->second.target = slot->object;
  return true;
}

bool ObjectRuntime::rootClear(RootId root) {
  std::lock_guard<std::mutex> lock(mu_);
  auto rit = roots_.find(root);
  if (rit == roots_.end()) return false;
  rit->second.target = kInvalidId;
  return true;
}

bool ObjectRuntime::inferHold(Handle holder, Handle held) {
  std::lock_guard<std::mutex> lock(mu_);
  HandleSlot* a = slotOf(holder);
  HandleSlot* b = slotOf(held);
  if (!a || !b) return false;
  return inferHoldById(a->object, b->object);
}

bool ObjectRuntime::inferHoldById(ObjectId holder, ObjectId held) {
  // Called with mu_ held.
  Object* a = find(holder);
  Object* b = find(held);
  if (!a || !b || holder == held) return false;
  ++a->out_refs[held];
  ++b->in_refs[holder];
  return true;
}

bool ObjectRuntime::dropHold(Handle holder, Handle held) {
  std::lock_guard<std::mutex> lock(mu_);
  HandleSlot* a = slotOf(holder);
  HandleSlot* b = slotOf(held);
  if (!a || !b) return false;
  return dropHoldById(a->object, b->object);
}

bool ObjectRuntime::dropHoldById(ObjectId holder, ObjectId held) {
  // Called with mu_ held.
  Object* a = find(holder);
  Object* b = find(held);
  if (!a || !b) return false;
  auto oit = a->out_refs.find(held);
  auto iit = b->in_refs.find(holder);
  if (oit == a->out_refs.end() || iit == b->in_refs.end()) return false;
  if (--oit->second == 0) a->out_refs.erase(oit);
  if (--iit->second == 0) b->in_refs.erase(iit);
  return true;
}

bool ObjectRuntime::setSlot(Handle container, std::string slot_name,
                            Handle child) {
  std::lock_guard<std::mutex> lock(mu_);
  HandleSlot* c = slotOf(container);
  HandleSlot* h = slotOf(child);
  if (!c || !h) return false;
  Object* parent = find(c->object);
  Object* kid = find(h->object);
  if (!parent || !kid) return false;
  auto existing = parent->slots.find(slot_name);
  if (existing != parent->slots.end()) {
    eraseOutEdge(parent->id, existing->second);
  }
  parent->slots[slot_name] = kid->id;
  ++parent->out_refs[kid->id];
  ++kid->in_refs[parent->id];
  return true;
}

bool ObjectRuntime::clearSlot(Handle container, const std::string& slot_name) {
  std::lock_guard<std::mutex> lock(mu_);
  HandleSlot* c = slotOf(container);
  if (!c) return false;
  Object* parent = find(c->object);
  if (!parent) return false;
  auto it = parent->slots.find(slot_name);
  if (it == parent->slots.end()) return false;
  eraseOutEdge(parent->id, it->second);
  parent->slots.erase(it);
  return true;
}

bool ObjectRuntime::pin(Handle handle) {
  std::lock_guard<std::mutex> lock(mu_);
  HandleSlot* slot = slotOf(handle);
  if (!slot) return false;
  Object* obj = find(slot->object);
  if (!obj) return false;
  ++obj->pin_count;
  return true;
}

bool ObjectRuntime::unpin(Handle handle) {
  std::lock_guard<std::mutex> lock(mu_);
  HandleSlot* slot = slotOf(handle);
  if (!slot) return false;
  Object* obj = find(slot->object);
  if (!obj || obj->pin_count == 0) return false;
  --obj->pin_count;
  return true;
}

bool ObjectRuntime::pinById(ObjectId id) {
  std::lock_guard<std::mutex> lock(mu_);
  Object* obj = find(id);
  if (!obj) return false;
  ++obj->pin_count;
  return true;
}

bool ObjectRuntime::unpinById(ObjectId id) {
  std::lock_guard<std::mutex> lock(mu_);
  Object* obj = find(id);
  if (!obj || obj->pin_count == 0) return false;
  --obj->pin_count;
  return true;
}

}  // namespace objrt
