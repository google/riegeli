// Copyright 2019 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef RIEGELI_BASE_RECYCLING_POOL_H_
#define RIEGELI_BASE_RECYCLING_POOL_H_

#include <stddef.h>
#include <stdint.h>

#include <atomic>
#include <limits>
#include <list>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/base/attributes.h"
#include "absl/base/no_destructor.h"
#include "absl/base/optimization.h"
#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/inlined_vector.h"
#include "absl/container/node_hash_map.h"
#include "absl/log/absl_check.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "riegeli/base/arithmetic.h"
#include "riegeli/base/background_cleaner.h"
#include "riegeli/base/compare.h"

namespace riegeli {

// Options for `RecyclingPool` and `KeyedRecyclingPool`.
class RecyclingPoolOptions {
 public:
  RecyclingPoolOptions() noexcept
      : max_size_(uint32_t{kDefaultMaxSize}), thread_local_cache_(1) {}

  RecyclingPoolOptions(const RecyclingPoolOptions& that) = default;
  RecyclingPoolOptions& operator=(const RecyclingPoolOptions& that) = default;

  // Maximum number of objects to keep in a pool.
  //
  // For `RecyclingPool::global()` and `KeyedRecyclingPool::global()`, when
  // `thread_local_cache()` is `true`, `max_size() > 0`, and
  // `max_age() > absl::ZeroDuration()`, each active thread may additionally
  // cache up to 1 object in a thread-local slot (subject to `max_age()`).
  //
  // 0 effectively disables the pool: objects are destroyed immediately.
  //
  // Default: `kDefaultMaxSize` (16).
  static constexpr size_t kDefaultMaxSize = 16;
  RecyclingPoolOptions& set_max_size(size_t max_size) &
      ABSL_ATTRIBUTE_LIFETIME_BOUND {
    max_size_ = UnsignedMin(max_size, kMaxMaxSize);
    return *this;
  }
  RecyclingPoolOptions&& set_max_size(size_t max_size) &&
      ABSL_ATTRIBUTE_LIFETIME_BOUND {
    return std::move(set_max_size(max_size));
  }
  size_t max_size() const { return max_size_; }

  // Maximum time for keeping an object in a pool. Objects idling for more than
  // this will be evicted in a background thread.
  //
  // For thread-local slots used by `RecyclingPool::global()` and
  // `KeyedRecyclingPool::global()`, objects are evicted after `max_age() / 2`
  // to `max_age()` of idleness, which avoids calling `absl::Now()` on
  // steady-state recycling.
  //
  // `absl::InfiniteDuration()` disables time-based eviction.
  //
  // `absl::ZeroDuration()` lets objects be destroyed right after they are no
  // longer needed, but asynchronously, i.e. without blocking the calling
  // thread.
  //
  // Default: `kDefaultMaxAge` (`absl::Minutes(1)`).
  static constexpr absl::Duration kDefaultMaxAge = absl::Minutes(1);
  RecyclingPoolOptions& set_max_age(absl::Duration max_age) &
      ABSL_ATTRIBUTE_LIFETIME_BOUND {
    max_age_seconds_ = AgeToSeconds(max_age);
    return *this;
  }
  RecyclingPoolOptions&& set_max_age(absl::Duration max_age) &&
      ABSL_ATTRIBUTE_LIFETIME_BOUND {
    return std::move(set_max_age(max_age));
  }
  absl::Duration max_age() const {
    return max_age_seconds_ == std::numeric_limits<uint32_t>::max()
               ? absl::InfiniteDuration()
               : absl::Seconds(max_age_seconds_);
  }

  // If `true`, `RecyclingPool::global()` and `KeyedRecyclingPool::global()`
  // additionally cache up to 1 idle object per active thread in a thread-local
  // slot (when `max_size() > 0` and `max_age() > absl::ZeroDuration()`),
  // reducing mutex contention on the shared pool. Objects idling in a
  // thread-local slot are evicted after `max_age() / 2` to `max_age()`, which
  // avoids calling `absl::Now()` on steady-state recycling.
  //
  // `set_thread_local_cache(false)` disables the thread-local slot so that all
  // cached objects stay strictly within `max_size()` in the shared pool.
  //
  // Observed only by `RecyclingPool::global()` and
  // `KeyedRecyclingPool::global()`. Local pool instances never use a
  // thread-local slot.
  //
  // Default: `true`.
  RecyclingPoolOptions& set_thread_local_cache(bool thread_local_cache) &
      ABSL_ATTRIBUTE_LIFETIME_BOUND {
    thread_local_cache_ = thread_local_cache ? 1 : 0;
    return *this;
  }
  RecyclingPoolOptions&& set_thread_local_cache(bool thread_local_cache) &&
      ABSL_ATTRIBUTE_LIFETIME_BOUND {
    return std::move(set_thread_local_cache(thread_local_cache));
  }
  bool thread_local_cache() const { return thread_local_cache_ != 0; }

 private:
  // For `max_size_`, `thread_local_cache_`, and `max_age_seconds_`.
  template <typename T, typename Deleter, typename ShouldRecycle>
  friend class RecyclingPool;
  // For `max_size_`, `thread_local_cache_`, and `max_age_seconds_`.
  template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
  friend class KeyedRecyclingPool;

  static constexpr uint32_t kMaxMaxSize = (uint32_t{1} << 31) - 1;
  static constexpr uint32_t kDefaultMaxAgeSeconds =
      60;  // `AgeToSeconds(kDefaultMaxAge)`

  static uint32_t AgeToSeconds(absl::Duration age);  // Round up.

  bool is_default() const {
    return max_size_ == uint32_t{kDefaultMaxSize} && thread_local_cache_ != 0 &&
           max_age_seconds_ == kDefaultMaxAgeSeconds;
  }

  // Use `uint32_t` bit-fields instead of `size_t` and a separate `bool` to
  // keep the object size at 8 bytes across compilers (including MSVC).
  uint32_t max_size_ : 31;
  uint32_t thread_local_cache_ : 1;
  // Use `uint32_t` instead of `absl::Duration` to reduce the object size.
  // `std::numeric_limits<uint32_t>::max()` means `absl::InfiniteDuration()`.
  uint32_t max_age_seconds_ = kDefaultMaxAgeSeconds;
};

// Default `ShouldRecycle` predicate for `RecyclingPool` and
// `KeyedRecyclingPool` which recycles all objects.
struct DefaultShouldRecycle {
  template <typename T>
  bool operator()(const T* /*ptr*/) const {
    return true;
  }
};

// `RecyclingPool<T, Deleter, ShouldRecycle>` keeps a pool of idle objects of
// type `T`, so that instead of creating a new object of type `T`, an existing
// object can be recycled. This is helpful if constructing a new object is more
// expensive than resetting an existing object to the desired state.
//
// `Deleter` specifies how an object should be eventually deleted, like in
// `std::unique_ptr<T, Deleter>`.
//
// `ShouldRecycle` specifies a predicate over `T*` determining whether an object
// is suitable for recycling. If it returns `false`, the `Handle` destructor
// destroys the object immediately instead of putting it into the pool. If the
// condition depends on state outside the object, `DoNotRecycle()` can be used
// instead.
//
// `RecyclingPool` is thread-safe.
template <typename T, typename Deleter = std::default_delete<T>,
          typename ShouldRecycle = DefaultShouldRecycle>
class RecyclingPool : private BackgroundCleaner::Client {
 public:
  static_assert(std::is_default_constructible_v<ShouldRecycle>,
                "ShouldRecycle must be default-constructible");

  // A deleter which puts the object back into the pool.
  class Recycler;

  // A `std::unique_ptr` which puts the object back into the pool instead of
  // deleting it when `ShouldRecycle` returns `true`. If a particular object is
  // not suitable for recycling, `DoNotRecycle()` can be used.
  using Handle = std::unique_ptr<T, Recycler>;

  // A `std::unique_ptr` which deletes the object. If a particular object is
  // suitable for recycling, it can be put back into the pool using `RawPut()`.
  using RawHandle = std::unique_ptr<T, Deleter>;

  // A refurbisher which does nothing; see `Get()`.
  struct DefaultRefurbisher {
    void operator()(T* /*ptr*/) const {}
  };

  explicit RecyclingPool(RecyclingPoolOptions options = RecyclingPoolOptions())
      : max_age_seconds_(options.max_age_seconds_),
        ring_buffer_by_age_(options.max_size()) {}

  RecyclingPool(const RecyclingPool&) = delete;
  RecyclingPool& operator=(const RecyclingPool&) = delete;

  // Returns a default global pool specific to template parameters of
  // `RecyclingPool` and `options`.
  //
  // When `options.thread_local_cache()` is `true`, `options.max_size() > 0`,
  // and `options.max_age() > absl::ZeroDuration()`, each active thread may
  // additionally cache up to 1 idle object in a thread-local slot shared across
  // `global()` pools with the same template parameters. Pass
  // `set_thread_local_cache(false)` to disable the thread-local slot.
  static RecyclingPool& global(
      RecyclingPoolOptions options = RecyclingPoolOptions());

  // Deletes all objects stored in the pool.
  void Clear();

  // Creates an object, or returns an existing object from the pool if possible.
  //
  // `factory` takes no arguments and returns `RawHandle`. It is called to
  // create a new object.
  //
  // If `refurbisher` is specified, it takes a `T*` argument and its result is
  // ignored. It is called before returning an existing object.
  template <typename Factory, typename Refurbisher = DefaultRefurbisher>
  Handle Get(Factory&& factory,
             Refurbisher&& refurbisher = DefaultRefurbisher())
      ABSL_ATTRIBUTE_LIFETIME_BOUND;

  // Deletes the object immediately, does not return it into the pool.
  //
  // This can be called on the result of `Get()` if the object turned out to be
  // not suitable for recycling based on state outside the object. If the
  // condition can be determined from the object alone, prefer `ShouldRecycle`
  // so it applies automatically wherever a `Handle` is destroyed.
  //
  // Equivalent to calling the original `Deleter` if `object != nullptr`.
  static void DoNotRecycle(Handle object);

  // Like `Get()`, but the object is not returned into the pool by the
  // destructor of its handle. If the object is suitable for recycling, it can
  // be put back into the pool using `RawPut()`.
  template <typename Factory, typename Refurbisher = DefaultRefurbisher>
  RawHandle RawGet(Factory&& factory,
                   Refurbisher&& refurbisher = DefaultRefurbisher());

  // Puts an idle object into the pool for recycling if `object != nullptr` and
  // `ShouldRecycle` returns `true`, otherwise destroys it.
  void RawPut(RawHandle object);

 protected:
  bool TryCleanFast(absl::Time now) override;
  void Clean(absl::Time now) override;

 private:
  struct GlobalTag {};

  struct Entry {
    RawHandle object;
    absl::Time deadline;
  };

  explicit RecyclingPool(GlobalTag,
                         RecyclingPoolOptions options = RecyclingPoolOptions())
      : max_age_seconds_(options.max_age_seconds_),
        use_thread_local_(options.thread_local_cache() &&
                          options.max_size() > 0 &&
                          options.max_age_seconds_ > 0),
        ring_buffer_by_age_(options.max_size()) {}

  uint32_t max_age_seconds_;
  bool use_thread_local_ = false;
  absl::Mutex mutex_;
  // All objects, ordered by age (older to newer).
  uint32_t ring_buffer_end_ ABSL_GUARDED_BY(mutex_) = 0;
  uint32_t ring_buffer_size_ ABSL_GUARDED_BY(mutex_) = 0;
  // `ABSL_GUARDED_BY(mutex_)` for elements but not for `size()`.
  std::vector<Entry> ring_buffer_by_age_;
  // Declared last so that its destructor cancels cleaning before other members
  // are destroyed.
  BackgroundCleaner cleaner_{this};
};

// `KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>` keeps a pool of idle
// objects of type `T`, so that instead of creating a new object of type `T`, an
// existing object can be recycled. This is helpful if constructing a new object
// is more expensive than resetting an existing object to the desired state.
//
// `Deleter` specifies how an object should be eventually deleted, like in
// `std::unique_ptr<T, Deleter>`.
//
// `ShouldRecycle` specifies a predicate over `T*` determining whether an object
// is suitable for recycling. If it returns `false`, the `Handle` destructor
// destroys the object immediately instead of putting it into the pool. If the
// condition depends on state outside the object, `DoNotRecycle()` can be used
// instead.
//
// The `Key` parameter allows to find an object to reuse only among compatible
// objects, which should be assigned the same key. The `Key` type must be
// equality comparable, hashable (by `absl::Hash`), default constructible, and
// copyable.
//
// `KeyedRecyclingPool` is thread-safe.
template <typename T, typename Key, typename Deleter = std::default_delete<T>,
          typename ShouldRecycle = DefaultShouldRecycle>
class KeyedRecyclingPool : private BackgroundCleaner::Client {
 public:
  static_assert(std::is_default_constructible_v<ShouldRecycle>,
                "ShouldRecycle must be default-constructible");

  // A deleter which puts the object back into the pool.
  class Recycler;

  // A `std::unique_ptr` which puts the object back into the pool instead of
  // deleting it when `ShouldRecycle` returns `true`. If a particular object is
  // not suitable for recycling, `DoNotRecycle()` can be used.
  using Handle = std::unique_ptr<T, Recycler>;

  // A `std::unique_ptr` which deletes the object. If a particular object is
  // suitable for recycling, it can be put back into the pool using `RawPut()`.
  using RawHandle = std::unique_ptr<T, Deleter>;

  // A refurbisher which does nothing; see `Get()`.
  struct DefaultRefurbisher {
    void operator()(T* /*ptr*/) const {}
  };

  explicit KeyedRecyclingPool(
      RecyclingPoolOptions options = RecyclingPoolOptions())
      : max_size_(options.max_size_),
        max_age_seconds_(options.max_age_seconds_) {}

  KeyedRecyclingPool(const KeyedRecyclingPool&) = delete;
  KeyedRecyclingPool& operator=(const KeyedRecyclingPool&) = delete;

  // Returns a default global pool specific to template parameters of
  // `KeyedRecyclingPool` and `options`.
  //
  // When `options.thread_local_cache()` is `true`, `options.max_size() > 0`,
  // and `options.max_age() > absl::ZeroDuration()`, each active thread may
  // additionally cache up to 1 idle object in a thread-local slot shared across
  // `global()` pools with the same template parameters. Pass
  // `set_thread_local_cache(false)` to disable the thread-local slot.
  static KeyedRecyclingPool& global(
      RecyclingPoolOptions options = RecyclingPoolOptions());

  // Deletes all objects stored in the pool.
  void Clear();

  // Creates an object, or returns an existing object from the pool if possible.
  //
  // `factory` takes no arguments and returns `RawHandle`. It is called to
  // create a new object.
  //
  // If `refurbisher` is specified, it takes a `T*` argument and its result is
  // ignored. It is called before returning an existing object.
  template <typename Factory, typename Refurbisher = DefaultRefurbisher>
  Handle Get(Key key, Factory&& factory,
             Refurbisher&& refurbisher = DefaultRefurbisher())
      ABSL_ATTRIBUTE_LIFETIME_BOUND;

  // Deletes the object immediately, does not return it into the pool.
  //
  // This can be called on the result of `Get()` if the object turned out to be
  // not suitable for recycling based on state outside the object. If the
  // condition can be determined from the object alone, prefer `ShouldRecycle`
  // so it applies automatically wherever a `Handle` is destroyed.
  //
  // Equivalent to calling the original `Deleter` if `object != nullptr`.
  static void DoNotRecycle(Handle object);

  // Like `Get()`, but the object is not returned into the pool by the
  // destructor of its handle. If the object is suitable for recycling, it can
  // be put back into the pool using `RawPut()`.
  template <typename Factory, typename Refurbisher = DefaultRefurbisher>
  RawHandle RawGet(const Key& key, Factory&& factory,
                   Refurbisher&& refurbisher = DefaultRefurbisher());

  // Puts an idle object into the pool for recycling, possibly under a different
  // key, if `object != nullptr` and `ShouldRecycle` returns `true`, otherwise
  // destroys it.
  void RawPut(const Key& key, RawHandle object);

 protected:
  bool TryCleanFast(absl::Time now) override;
  void Clean(absl::Time now) override;

 private:
  struct GlobalTag {};

  struct ByAgeEntry {
    explicit ByAgeEntry(const Key& key, absl::Time deadline)
        : key(key), deadline(deadline) {}

    Key key;
    absl::Time deadline;
  };

  // Adding or removing elements in `ByAge` must not invalidate other iterators.
  using ByAge = std::list<ByAgeEntry>;

  struct ByKeyEntry {
    ByKeyEntry(RawHandle object, typename ByAge::iterator by_age_iter)
        : object(std::move(object)), by_age_iter(by_age_iter) {}

    RawHandle object;
    typename ByAge::iterator by_age_iter;
  };

  // `std::list` has a smaller overhead than `std::deque` for short sequences.
  using ByKeyEntries = std::list<ByKeyEntry>;

  using ByKey = absl::flat_hash_map<Key, ByKeyEntries>;

  // Removes a cached tombstone entry (`cache_`) if it is at the front of
  // `by_age_`. If the oldest remaining entry has expired (`deadline <= now`),
  // returns its `by_key_` iterator. Otherwise sets `deadline` to the next
  // remaining deadline (or `absl::InfiniteFuture()` if `by_age_` is empty) and
  // returns `by_key_.end()`.
  typename ByKey::iterator FindNextExpired(absl::Time now, absl::Time& deadline)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  explicit KeyedRecyclingPool(
      GlobalTag, RecyclingPoolOptions options = RecyclingPoolOptions())
      : max_size_(options.max_size_),
        max_age_seconds_(options.max_age_seconds_),
        use_thread_local_(options.thread_local_cache() &&
                          options.max_size() > 0 &&
                          options.max_age_seconds_ > 0) {}

  uint32_t max_size_;
  uint32_t max_age_seconds_;
  bool use_thread_local_ = false;
  absl::Mutex mutex_;
  // The key of each object, ordered by the age of the object (older to
  // newer).
  ByAge by_age_ ABSL_GUARDED_BY(mutex_);
  // Objects grouped by their keys. Within each map value the list of objects is
  // non-empty and is ordered by their age (older to newer). Each object is
  // associated with the matching `by_age_` iterator.
  ByKey by_key_ ABSL_GUARDED_BY(mutex_);
  // Optimization for `Get()` followed by `Put()` with a matching key.
  // If `cache_ != by_key_.end()`, then `cache_->second.back().object` was
  // replaced with `nullptr` instead of erasing the corresponding entries,
  // to avoid allocating them again if a matching objects is put again.
  typename ByKey::iterator cache_ ABSL_GUARDED_BY(mutex_) = by_key_.end();
  // Declared last so that its destructor cancels cleaning before other members
  // are destroyed.
  BackgroundCleaner cleaner_{this};
};

// Implementation details follow.

inline uint32_t RecyclingPoolOptions::AgeToSeconds(absl::Duration age) {
  if (age >= absl::Seconds(std::numeric_limits<uint32_t>::max())) {
    return std::numeric_limits<uint32_t>::max();
  }
  if (age <= absl::ZeroDuration()) return 0;
  int64_t seconds = absl::ToInt64Seconds(age);
  if (age != absl::Seconds(seconds)) ++seconds;  // Round up.
  return IntCast<uint32_t>(seconds);
}

namespace recycling_pool_internal {

template <typename RecyclingPool, typename Deleter>
class RecyclerRepr {
 public:
  RecyclerRepr() = default;

  explicit RecyclerRepr(RecyclingPool* pool, Deleter&& deleter)
      : deleter_(std::move(deleter)), pool_(pool) {}

  RecyclingPool* pool() const { return pool_; }

  Deleter& deleter() { return deleter_; }
  const Deleter& deleter() const { return deleter_; }

 private:
  ABSL_ATTRIBUTE_NO_UNIQUE_ADDRESS Deleter deleter_;
  RecyclingPool* pool_ = nullptr;
};

struct RecyclingPoolOptionsKey : WithEqual<RecyclingPoolOptionsKey> {
  explicit RecyclingPoolOptionsKey(uint32_t max_size, bool thread_local_cache,
                                   uint32_t max_age_seconds)
      : max_size(max_size),
        thread_local_cache(thread_local_cache ? 1 : 0),
        max_age_seconds(max_age_seconds) {}

  friend bool operator==(const RecyclingPoolOptionsKey& a,
                         const RecyclingPoolOptionsKey& b) {
    return a.max_size == b.max_size &&
           a.thread_local_cache == b.thread_local_cache &&
           a.max_age_seconds == b.max_age_seconds;
  }

  template <typename HashState>
  friend HashState AbslHashValue(HashState hash_state,
                                 const RecyclingPoolOptionsKey& self) {
    return HashState::combine(std::move(hash_state), uint32_t{self.max_size},
                              self.thread_local_cache != 0,
                              self.max_age_seconds);
  }

  uint32_t max_size : 31;
  uint32_t thread_local_cache : 1;
  uint32_t max_age_seconds;
};

// Computes the next tick deadline (`now + max_age_seconds / 2`), rounded to the
// nearest whole second when `max_age_seconds >= 2` so staggered per-thread
// slots coalesce into at most one timer wakeup per second without drifting.
inline absl::Time NextTickDeadline(absl::Time now, uint32_t max_age_seconds) {
  absl::Time deadline =
      now + absl::Milliseconds(int64_t{max_age_seconds} * 500);
  if (max_age_seconds >= 2) {
    deadline = absl::FromUnixSeconds(
        absl::ToUnixSeconds(deadline + absl::Milliseconds(500)));
  }
  return deadline;
}

struct ThreadLocalSlotNode {
  ThreadLocalSlotNode* prev = this;
  ThreadLocalSlotNode* next = this;
};

// Process-wide intrusive list of live `Slot` objects for a given `global()`
// pool template instantiation. Touched only on first access by a thread, thread
// exit, and `Clear()`.
template <typename Slot>
class ThreadLocalSlotList {
 public:
  static ThreadLocalSlotList& global() {
    static absl::NoDestructor<ThreadLocalSlotList> list;
    return *list;
  }

  ThreadLocalSlotList() = default;

  ThreadLocalSlotList(const ThreadLocalSlotList&) = delete;
  ThreadLocalSlotList& operator=(const ThreadLocalSlotList&) = delete;

  void Link(ThreadLocalSlotNode* node) ABSL_LOCKS_EXCLUDED(mutex_) {
    absl::MutexLock lock(mutex_);
    node->prev = &head_;
    node->next = head_.next;
    head_.next->prev = node;
    head_.next = node;
  }

  void Unlink(ThreadLocalSlotNode* node) ABSL_LOCKS_EXCLUDED(mutex_) {
    absl::MutexLock lock(mutex_);
    node->prev->next = node->next;
    node->next->prev = node->prev;
    node->prev = nullptr;
    node->next = nullptr;
  }

  // Cancels cleaning and clears every currently live slot without holding
  // `mutex_` during `Slot::Clear()` or object destruction.
  void ClearAll() ABSL_LOCKS_EXCLUDED(mutex_) {
    absl::InlinedVector<Slot*, 16> slots;
    {
      absl::MutexLock lock(mutex_);
      for (ThreadLocalSlotNode* node = head_.next; node != &head_;
           node = node->next) {
        Slot* const slot = static_cast<Slot*>(node);
        slot->Ref();
        slots.push_back(slot);
      }
    }
    for (Slot* const slot : slots) {
      slot->Clear();
      slot->Unref();
    }
  }

 private:
  absl::Mutex mutex_;
  ThreadLocalSlotNode head_ ABSL_GUARDED_BY(mutex_);
};

template <typename RawHandle>
struct UnkeyedSlotEntry {
  bool empty() const { return object == nullptr; }

  RawHandle object;
};

template <typename Key, typename RawHandle>
struct KeyedSlotEntry {
  bool empty() const { return object == nullptr; }

  std::optional<Key> key;
  RawHandle object;
};

// Per-thread 1-element cache slot registered with `BackgroundCleaner`, shared
// across `global()` pools with the same template parameters (`Tag`).
template <typename Entry, typename Tag>
class alignas(ABSL_CACHELINE_SIZE) ThreadLocalSlot
    : private ThreadLocalSlotNode,
      private BackgroundCleaner::Client {
 public:
  ThreadLocalSlot() {
    ThreadLocalSlotList<ThreadLocalSlot>::global().Link(this);
  }

  ThreadLocalSlot(const ThreadLocalSlot&) = delete;
  ThreadLocalSlot& operator=(const ThreadLocalSlot&) = delete;

  void Ref() { refcount_.fetch_add(1, std::memory_order_relaxed); }

  // Must not be called under `ThreadLocalSlotList`'s mutex or `mutex_`.
  void Unref() ABSL_LOCKS_EXCLUDED(mutex_) {
    if (refcount_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      delete this;
    }
  }

  // Overload for `RecyclingPool`.
  decltype(Entry::object) TryGet() ABSL_LOCKS_EXCLUDED(mutex_) {
    absl::MutexLock lock(mutex_);
    return std::move(entry_.object);
  }

  // Overload for `KeyedRecyclingPool`.
  template <typename Key>
  decltype(Entry::object) TryGet(const Key& key) ABSL_LOCKS_EXCLUDED(mutex_) {
    absl::MutexLock lock(mutex_);
    if (entry_.object != nullptr && *entry_.key == key) {
      entry_.key.reset();
      return std::move(entry_.object);
    }
    return nullptr;
  }

  // Overload for `RecyclingPool`.
  //
  // Stores `object` in the slot and returns any previous object to be spilled
  // into the shared pool.
  template <typename RawHandle>
  RawHandle Put(RawHandle object, uint32_t max_age_seconds)
      ABSL_LOCKS_EXCLUDED(mutex_) {
    absl::MutexLock lock(mutex_);
    RawHandle evicted = std::exchange(entry_.object, std::move(object));
    ScheduleOnPutLocked(max_age_seconds);
    return evicted;
  }

  // Overload for `KeyedRecyclingPool`.
  //
  // Stores `(key, object)` in the slot. If the slot already held an object,
  // stores its key in `evicted_key` and returns it to be spilled into the
  // shared pool.
  template <typename Key, typename RawHandle>
  RawHandle Put(const Key& key, RawHandle object, uint32_t max_age_seconds,
                std::optional<Key>& evicted_key) ABSL_LOCKS_EXCLUDED(mutex_) {
    RawHandle evicted;
    absl::MutexLock lock(mutex_);
    if (entry_.object != nullptr) {
      evicted_key = std::move(entry_.key);
      evicted = std::move(entry_.object);
    }
    entry_.key.emplace(key);
    entry_.object = std::move(object);
    ScheduleOnPutLocked(max_age_seconds);
    return evicted;
  }

  // Cancels pending cleaning and destroys any cached object outside `mutex_`.
  // Must not be called under `ThreadLocalSlotList`'s mutex or `mutex_`.
  void Clear() ABSL_LOCKS_EXCLUDED(mutex_) {
    Entry evicted;
    {
      absl::MutexLock lock(mutex_);
      evicted = std::exchange(entry_, Entry());
      ++clearing_count_;
    }
    cleaner_.Cancel();
    absl::MutexLock lock(mutex_);
    if (--clearing_count_ == 0) {
      if (entry_.empty() ||
          max_age_seconds_ == std::numeric_limits<uint32_t>::max()) {
        scheduled_ = false;
        used_ = false;
      } else {
        scheduled_ = true;
        used_ = true;
        cleaner_.Schedule(NextTickDeadline(absl::Now(), max_age_seconds_));
      }
    }
    // Destroy `evicted` after releasing `mutex_`.
  }

  void OnThreadExit() ABSL_LOCKS_EXCLUDED(mutex_) {
    ThreadLocalSlotList<ThreadLocalSlot>::global().Unlink(this);
    Unref();
  }

 protected:
  bool TryCleanFast(absl::Time now) override ABSL_LOCKS_EXCLUDED(mutex_) {
    absl::MutexLock lock(mutex_);
    if (entry_.empty() || clearing_count_ > 0 ||
        max_age_seconds_ == std::numeric_limits<uint32_t>::max()) {
      scheduled_ = false;
      used_ = false;
      return true;
    }
    if (!used_) return false;
    used_ = false;
    cleaner_.Schedule(NextTickDeadline(now, max_age_seconds_));
    return true;
  }

  void Clean(absl::Time now) override ABSL_LOCKS_EXCLUDED(mutex_) {
    Entry evicted;
    absl::MutexLock lock(mutex_);
    if (entry_.empty() || clearing_count_ > 0 ||
        max_age_seconds_ == std::numeric_limits<uint32_t>::max()) {
      scheduled_ = false;
      used_ = false;
      return;
    }
    if (used_) {
      used_ = false;
      cleaner_.Schedule(NextTickDeadline(now, max_age_seconds_));
    } else {
      evicted = std::exchange(entry_, Entry());
      scheduled_ = false;
    }
    // Destroy `evicted` after releasing `mutex_`.
  }

 private:
  friend class ThreadLocalSlotList<ThreadLocalSlot>;

  // Destroyed only via `Unref()`.
  ~ThreadLocalSlot() override = default;

  // Updates scheduling state for a `Put()` and arms `cleaner_` on the cold path
  // when no cleaning is pending or `max_age_seconds` shrank.
  void ScheduleOnPutLocked(uint32_t max_age_seconds)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    const uint32_t prev_max_age_seconds =
        std::exchange(max_age_seconds_, max_age_seconds);
    if (ABSL_PREDICT_FALSE(clearing_count_ > 0) ||
        max_age_seconds == std::numeric_limits<uint32_t>::max()) {
      return;
    }
    if (ABSL_PREDICT_FALSE(!scheduled_)) {
      scheduled_ = true;
      used_ = true;
      cleaner_.Schedule(NextTickDeadline(absl::Now(), max_age_seconds));
      return;
    }
    used_ = true;
    if (ABSL_PREDICT_FALSE(max_age_seconds < prev_max_age_seconds)) {
      cleaner_.Schedule(NextTickDeadline(absl::Now(), max_age_seconds));
    }
  }

  std::atomic<size_t> refcount_{1};
  absl::Mutex mutex_;
  Entry entry_ ABSL_GUARDED_BY(mutex_);
  uint32_t max_age_seconds_ ABSL_GUARDED_BY(mutex_) = 0;
  uint32_t clearing_count_ ABSL_GUARDED_BY(mutex_) = 0;
  bool scheduled_ ABSL_GUARDED_BY(mutex_) = false;
  bool used_ ABSL_GUARDED_BY(mutex_) = false;
  // Declared last so that its destructor cancels cleaning before `entry_` and
  // `mutex_` are destroyed.
  BackgroundCleaner cleaner_{this};
};

// Per-thread storage for one lazily allocated `Slot` per template
// instantiation. Uses a trivial `thread_local` pointer on the hot path so no
// dynamic TLS-init guard runs and reading the sentinel after thread teardown
// remains valid.
template <typename Slot>
class ThreadLocalSlotStorage {
 public:
  // Returns the current thread's slot if initialized and live, or `nullptr`.
  static Slot* TryGet() {
    Slot* const slot = slot_ptr_;
    return ABSL_PREDICT_TRUE(reinterpret_cast<uintptr_t>(slot) > kDestroyed)
               ? slot
               : nullptr;
  }

  // Returns the current thread's slot, lazily creating it on first use, or
  // `nullptr` if this thread has already torn down its slot during thread exit.
  static Slot* GetOrCreate() {
    Slot* const slot = slot_ptr_;
    if (ABSL_PREDICT_TRUE(reinterpret_cast<uintptr_t>(slot) > kDestroyed)) {
      return slot;
    }
    return GetOrCreateSlow();
  }

 private:
  static constexpr uintptr_t kDestroyed = 1;

  ABSL_ATTRIBUTE_NOINLINE static Slot* GetOrCreateSlow() {
    if (ABSL_PREDICT_FALSE(reinterpret_cast<uintptr_t>(slot_ptr_) ==
                           kDestroyed)) {
      return nullptr;
    }
    struct Guard {
      explicit Guard(Slot* slot) : slot(slot) {}

      Guard(const Guard&) = delete;
      Guard& operator=(const Guard&) = delete;

      ~Guard() {
        slot_ptr_ = reinterpret_cast<Slot*>(kDestroyed);
        slot->OnThreadExit();
      }
      Slot* slot;
    };
    Slot* const slot = new Slot();
    static thread_local Guard guard(slot);
    slot_ptr_ = slot;
    return slot;
  }

  // `nullptr`: not yet initialized on this thread.
  // `kDestroyed`: already destroyed during thread exit.
  // Otherwise: live `Slot*` owned by `Guard` on this thread.
  ABSL_CONST_INIT static inline thread_local Slot* slot_ptr_ = nullptr;
};

}  // namespace recycling_pool_internal

template <typename T, typename Deleter, typename ShouldRecycle>
class RecyclingPool<T, Deleter, ShouldRecycle>::Recycler {
 public:
  Recycler() = default;

  explicit Recycler(RecyclingPool* pool, Deleter&& deleter)
      : repr_(pool, std::move(deleter)) {
    ABSL_DCHECK(repr_.pool() != nullptr)
        << "Failed precondition of Recycler: null RecyclingPool pointer";
  }

  void operator()(T* ptr) const {
    ABSL_DCHECK(repr_.pool() != nullptr)
        << "Failed precondition of RecyclingPool::Recycler: "
           "default-constructed recycler used with an object";
    repr_.pool()->RawPut(RawHandle(ptr, original_deleter()));
  }

  Deleter& original_deleter() { return repr_.deleter(); }
  const Deleter& original_deleter() const { return repr_.deleter(); }

 private:
  recycling_pool_internal::RecyclerRepr<RecyclingPool, Deleter> repr_;
};

template <typename T, typename Deleter, typename ShouldRecycle>
RecyclingPool<T, Deleter, ShouldRecycle>&
RecyclingPool<T, Deleter, ShouldRecycle>::global(RecyclingPoolOptions options) {
  if (ABSL_PREDICT_TRUE(options.is_default())) {
    struct alignas(ABSL_CACHELINE_SIZE) DefaultPool {
      RecyclingPool pool{GlobalTag()};
    };
    static absl::NoDestructor<DefaultPool> default_pool;
    return default_pool->pool;
  }
  class alignas(ABSL_CACHELINE_SIZE) Pools {
   public:
    RecyclingPool& GetPool(RecyclingPoolOptions options) {
      std::pair<const recycling_pool_internal::RecyclingPoolOptionsKey,
                PoolWrapper>* cached = cache_.load(std::memory_order_acquire);
      const recycling_pool_internal::RecyclingPoolOptionsKey options_key(
          options.max_size_,
          options.thread_local_cache() && options.max_size_ > 0 &&
              options.max_age_seconds_ > 0,
          options.max_age_seconds_);
      if (ABSL_PREDICT_FALSE(cached == nullptr ||
                             cached->first != options_key)) {
        absl::MutexLock lock(mutex_);
        const auto iter = pools_.try_emplace(options_key, options).first;
        cached = &*iter;
        cache_.store(cached, std::memory_order_release);
      }
      return cached->second.pool;
    }

   private:
    struct PoolWrapper {
      explicit PoolWrapper(RecyclingPoolOptions options)
          : pool(GlobalTag(), options) {}
      RecyclingPool pool;
    };

    // If not `nullptr`, points to the most recently returned node from
    // `pools_`.
    std::atomic<std::pair<
        const recycling_pool_internal::RecyclingPoolOptionsKey, PoolWrapper>*>
        cache_{nullptr};
    absl::Mutex mutex_;
    // Pointer stability required for `GetPool()`, node stability required for
    // `cache_`.
    absl::node_hash_map<recycling_pool_internal::RecyclingPoolOptionsKey,
                        PoolWrapper>
        pools_ ABSL_GUARDED_BY(mutex_);
  };

  static absl::NoDestructor<Pools> pools;
  return pools->GetPool(options);
}

template <typename T, typename Deleter, typename ShouldRecycle>
void RecyclingPool<T, Deleter, ShouldRecycle>::Clear() {
  cleaner_.Cancel();
  if (use_thread_local_) {
    recycling_pool_internal::ThreadLocalSlotList<
        recycling_pool_internal::ThreadLocalSlot<
            recycling_pool_internal::UnkeyedSlotEntry<RawHandle>,
            RecyclingPool>>::global()
        .ClearAll();
  }
  absl::InlinedVector<RawHandle, 16> evicted;
  absl::MutexLock lock(mutex_);
  evicted.reserve(ring_buffer_size_);
  while (ring_buffer_size_ > 0) {
    if (ring_buffer_end_ == 0) {
      ring_buffer_end_ = IntCast<uint32_t>(ring_buffer_by_age_.size());
    }
    --ring_buffer_end_;
    --ring_buffer_size_;
    evicted.push_back(std::move(ring_buffer_by_age_[ring_buffer_end_].object));
  }
  // Destroy `evicted` after releasing `mutex_`.
}

template <typename T, typename Deleter, typename ShouldRecycle>
template <typename Factory, typename Refurbisher>
typename RecyclingPool<T, Deleter, ShouldRecycle>::Handle
RecyclingPool<T, Deleter, ShouldRecycle>::Get(Factory&& factory,
                                              Refurbisher&& refurbisher)
    ABSL_ATTRIBUTE_LIFETIME_BOUND {
  RawHandle returned = RawGet(std::forward<Factory>(factory),
                              std::forward<Refurbisher>(refurbisher));
  return Handle(returned.release(),
                Recycler(this, std::move(returned.get_deleter())));
}

template <typename T, typename Deleter, typename ShouldRecycle>
void RecyclingPool<T, Deleter, ShouldRecycle>::DoNotRecycle(Handle object) {
  T* const ptr = object.release();
  if (ptr != nullptr) object.get_deleter().original_deleter()(ptr);
}

template <typename T, typename Deleter, typename ShouldRecycle>
template <typename Factory, typename Refurbisher>
typename RecyclingPool<T, Deleter, ShouldRecycle>::RawHandle
RecyclingPool<T, Deleter, ShouldRecycle>::RawGet(Factory&& factory,
                                                 Refurbisher&& refurbisher) {
  RawHandle returned;
  if (use_thread_local_) {
    using ThreadLocalSlot = recycling_pool_internal::ThreadLocalSlot<
        recycling_pool_internal::UnkeyedSlotEntry<RawHandle>, RecyclingPool>;
    if (ThreadLocalSlot* const slot =
            recycling_pool_internal::ThreadLocalSlotStorage<
                ThreadLocalSlot>::TryGet();
        ABSL_PREDICT_TRUE(slot != nullptr)) {
      returned = slot->TryGet();
      if (ABSL_PREDICT_TRUE(returned != nullptr)) {
        std::forward<Refurbisher>(refurbisher)(returned.get());
        return returned;
      }
    }
  }
  {
    absl::MutexLock lock(mutex_);
    if (ABSL_PREDICT_TRUE(ring_buffer_size_ > 0)) {
      if (ring_buffer_end_ == 0) {
        ring_buffer_end_ = IntCast<uint32_t>(ring_buffer_by_age_.size());
      }
      --ring_buffer_end_;
      --ring_buffer_size_;
      // Return the newest entry.
      returned = std::move(ring_buffer_by_age_[ring_buffer_end_].object);
    }
  }
  if (ABSL_PREDICT_TRUE(returned != nullptr)) {
    std::forward<Refurbisher>(refurbisher)(returned.get());
  } else {
    returned = std::forward<Factory>(factory)();
  }
  return returned;
}

template <typename T, typename Deleter, typename ShouldRecycle>
void RecyclingPool<T, Deleter, ShouldRecycle>::RawPut(RawHandle object) {
  if (ABSL_PREDICT_FALSE(ring_buffer_by_age_.empty()) ||
      ABSL_PREDICT_FALSE(object == nullptr) ||
      ABSL_PREDICT_FALSE(!ShouldRecycle()(object.get()))) {
    return;
  }
  if (use_thread_local_) {
    using ThreadLocalSlot = recycling_pool_internal::ThreadLocalSlot<
        recycling_pool_internal::UnkeyedSlotEntry<RawHandle>, RecyclingPool>;
    if (ThreadLocalSlot* const slot =
            recycling_pool_internal::ThreadLocalSlotStorage<
                ThreadLocalSlot>::GetOrCreate();
        ABSL_PREDICT_TRUE(slot != nullptr)) {
      object = slot->Put(std::move(object), max_age_seconds_);
      if (ABSL_PREDICT_TRUE(object == nullptr)) return;
    }
  }
  RawHandle evicted;
  absl::Time deadline = absl::InfiniteFuture();
  {
    absl::MutexLock lock(mutex_);
    // Add a newest entry. Evict the oldest entry if the pool is full.
    if (max_age_seconds_ != std::numeric_limits<uint32_t>::max()) {
      deadline = absl::Now() + absl::Seconds(max_age_seconds_);
    }
    Entry& entry = ring_buffer_by_age_[ring_buffer_end_];
    evicted = std::exchange(entry.object, std::move(object));
    entry.deadline = deadline;
    ++ring_buffer_end_;
    if (ring_buffer_end_ == ring_buffer_by_age_.size()) ring_buffer_end_ = 0;
    if (ABSL_PREDICT_TRUE(ring_buffer_size_ < ring_buffer_by_age_.size())) {
      ++ring_buffer_size_;
    }
    if (ring_buffer_size_ > 1 || deadline == absl::InfiniteFuture()) {
      // No need to schedule cleaning.
      return;
    }
  }
  // Schedule cleaning and destroy `evicted` after releasing `mutex_`.
  cleaner_.Schedule(deadline);
}

template <typename T, typename Deleter, typename ShouldRecycle>
bool RecyclingPool<T, Deleter, ShouldRecycle>::TryCleanFast(absl::Time now) {
  absl::Time deadline;
  {
    absl::MutexLock lock(mutex_);
    if (ring_buffer_size_ == 0) return true;
    size_t index = ring_buffer_end_;
    if (index < ring_buffer_size_) index += ring_buffer_by_age_.size();
    index -= ring_buffer_size_;
    deadline = ring_buffer_by_age_[index].deadline;
    if (deadline <= now) return false;
  }
  cleaner_.Schedule(deadline);
  return true;
}

template <typename T, typename Deleter, typename ShouldRecycle>
void RecyclingPool<T, Deleter, ShouldRecycle>::Clean(absl::Time now) {
  absl::InlinedVector<RawHandle, 16> evicted;
  absl::Time deadline = absl::InfiniteFuture();
  {
    absl::MutexLock lock(mutex_);
    size_t index = ring_buffer_end_;
    if (index < ring_buffer_size_) index += ring_buffer_by_age_.size();
    index -= ring_buffer_size_;
    for (;;) {
      if (ring_buffer_size_ == 0) {
        // Everything evicted, no need to schedule cleaning.
        break;
      }
      Entry& entry = ring_buffer_by_age_[index];
      if (entry.deadline > now) {
        // Schedule cleaning for the remaining entries.
        deadline = entry.deadline;
        break;
      }
      // Evict the oldest entry.
      evicted.push_back(std::move(entry.object));
      ++index;
      if (index == ring_buffer_by_age_.size()) index = 0;
      --ring_buffer_size_;
    }
  }
  // Schedule cleaning and destroy `evicted` after releasing `mutex_`.
  cleaner_.Schedule(deadline);
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
class KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::Recycler {
 public:
  Recycler() = default;

  explicit Recycler(KeyedRecyclingPool* pool, Key&& key, Deleter&& deleter)
      : repr_(pool, std::move(deleter)), key_(std::move(key)) {
    ABSL_DCHECK(repr_.pool() != nullptr)
        << "Failed precondition of Recycler: null KeyedRecyclingPool pointer";
  }

  void operator()(T* ptr) const {
    ABSL_DCHECK(repr_.pool() != nullptr)
        << "Failed precondition of KeyedRecyclingPool::Recycler: "
           "default-constructed recycler used with an object";
    repr_.pool()->RawPut(key_, RawHandle(ptr, original_deleter()));
  }

  Deleter& original_deleter() { return repr_.deleter(); }
  const Deleter& original_deleter() const { return repr_.deleter(); }

 private:
  recycling_pool_internal::RecyclerRepr<KeyedRecyclingPool, Deleter> repr_;
  Key key_;
};

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>&
KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::global(
    RecyclingPoolOptions options) {
  if (ABSL_PREDICT_TRUE(options.is_default())) {
    struct alignas(ABSL_CACHELINE_SIZE) DefaultPool {
      KeyedRecyclingPool pool{GlobalTag()};
    };
    static absl::NoDestructor<DefaultPool> default_pool;
    return default_pool->pool;
  }
  class alignas(ABSL_CACHELINE_SIZE) Pools {
   public:
    KeyedRecyclingPool& GetPool(RecyclingPoolOptions options) {
      std::pair<const recycling_pool_internal::RecyclingPoolOptionsKey,
                PoolWrapper>* cached = cache_.load(std::memory_order_acquire);
      const recycling_pool_internal::RecyclingPoolOptionsKey options_key(
          options.max_size_,
          options.thread_local_cache() && options.max_size_ > 0 &&
              options.max_age_seconds_ > 0,
          options.max_age_seconds_);
      if (ABSL_PREDICT_FALSE(cached == nullptr ||
                             cached->first != options_key)) {
        absl::MutexLock lock(mutex_);
        const auto iter = pools_.try_emplace(options_key, options).first;
        cached = &*iter;
        cache_.store(cached, std::memory_order_release);
      }
      return cached->second.pool;
    }

   private:
    struct PoolWrapper {
      explicit PoolWrapper(RecyclingPoolOptions options)
          : pool(GlobalTag(), options) {}
      KeyedRecyclingPool pool;
    };

    // If not `nullptr`, points to the most recently returned node from
    // `pools_`.
    std::atomic<std::pair<
        const recycling_pool_internal::RecyclingPoolOptionsKey, PoolWrapper>*>
        cache_{nullptr};
    absl::Mutex mutex_;
    // Pointer stability required for `GetPool()`, node stability required for
    // `cache_`.
    absl::node_hash_map<recycling_pool_internal::RecyclingPoolOptionsKey,
                        PoolWrapper>
        pools_ ABSL_GUARDED_BY(mutex_);
  };

  static absl::NoDestructor<Pools> pools;
  return pools->GetPool(options);
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
void KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::Clear() {
  cleaner_.Cancel();
  if (use_thread_local_) {
    recycling_pool_internal::ThreadLocalSlotList<
        recycling_pool_internal::ThreadLocalSlot<
            recycling_pool_internal::KeyedSlotEntry<Key, RawHandle>,
            KeyedRecyclingPool>>::global()
        .ClearAll();
  }
  ByAge evicted_by_age;
  ByKey evicted_by_key;
  absl::MutexLock lock(mutex_);
  evicted_by_age = std::exchange(by_age_, ByAge());
  evicted_by_key = std::exchange(by_key_, ByKey());
  cache_ = by_key_.end();
  // Destroy `evicted_by_age` and `evicted_by_key` after releasing `mutex_`.
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
template <typename Factory, typename Refurbisher>
typename KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::Handle
KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::Get(
    Key key, Factory&& factory,
    Refurbisher&& refurbisher) ABSL_ATTRIBUTE_LIFETIME_BOUND {
  RawHandle returned = RawGet(key, std::forward<Factory>(factory),
                              std::forward<Refurbisher>(refurbisher));
  return Handle(
      returned.release(),
      Recycler(this, std::move(key), std::move(returned.get_deleter())));
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
void KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::DoNotRecycle(
    Handle object) {
  T* const ptr = object.release();
  if (ptr != nullptr) object.get_deleter().original_deleter()(ptr);
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
template <typename Factory, typename Refurbisher>
typename KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::RawHandle
KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::RawGet(
    const Key& key, Factory&& factory, Refurbisher&& refurbisher) {
  RawHandle returned;
  if (use_thread_local_) {
    using ThreadLocalSlot = recycling_pool_internal::ThreadLocalSlot<
        recycling_pool_internal::KeyedSlotEntry<Key, RawHandle>,
        KeyedRecyclingPool>;
    if (ThreadLocalSlot* const slot =
            recycling_pool_internal::ThreadLocalSlotStorage<
                ThreadLocalSlot>::TryGet();
        ABSL_PREDICT_TRUE(slot != nullptr)) {
      returned = slot->TryGet(key);
      if (ABSL_PREDICT_TRUE(returned != nullptr)) {
        std::forward<Refurbisher>(refurbisher)(returned.get());
        return returned;
      }
    }
  }
  {
    absl::MutexLock lock(mutex_);
    if (cache_ != by_key_.end()) {
      // Finish erasing the cached entry.
      ByKeyEntries& by_key_entries = cache_->second;
      ABSL_DCHECK(!by_key_entries.empty())
          << "Failed invariant of KeyedRecyclingPool: "
             "empty by_key_ value";
      ABSL_DCHECK(by_key_entries.back().object == nullptr)
          << "Failed invariant of KeyedRecyclingPool: "
             "non-nullptr object pointed to by cache_";
      by_age_.erase(by_key_entries.back().by_age_iter);
      by_key_entries.pop_back();
      if (by_key_entries.empty()) by_key_.erase(cache_);
    }
    const typename ByKey::iterator by_key_iter = by_key_.find(key);
    if (ABSL_PREDICT_TRUE(by_key_iter != by_key_.end())) {
      // Return the newest entry with this key.
      ByKeyEntries& by_key_entries = by_key_iter->second;
      ABSL_DCHECK(!by_key_entries.empty())
          << "Failed invariant of KeyedRecyclingPool: "
             "empty by_key_ value";
      ABSL_DCHECK(by_key_entries.back().object != nullptr)
          << "Failed invariant of KeyedRecyclingPool: "
             "nullptr object not pointed to by cache_";
      returned = std::move(by_key_entries.back().object);
    }
    cache_ = by_key_iter;
  }
  if (ABSL_PREDICT_TRUE(returned != nullptr)) {
    std::forward<Refurbisher>(refurbisher)(returned.get());
  } else {
    returned = std::forward<Factory>(factory)();
  }
  return returned;
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
void KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::RawPut(
    const Key& key, RawHandle object) {
  if (ABSL_PREDICT_FALSE(max_size_ == 0) ||
      ABSL_PREDICT_FALSE(object == nullptr) ||
      ABSL_PREDICT_FALSE(!ShouldRecycle()(object.get()))) {
    return;
  }
  std::optional<Key> spilled_key;
  const Key* put_key = &key;
  if (use_thread_local_) {
    using ThreadLocalSlot = recycling_pool_internal::ThreadLocalSlot<
        recycling_pool_internal::KeyedSlotEntry<Key, RawHandle>,
        KeyedRecyclingPool>;
    if (ThreadLocalSlot* const slot =
            recycling_pool_internal::ThreadLocalSlotStorage<
                ThreadLocalSlot>::GetOrCreate();
        ABSL_PREDICT_TRUE(slot != nullptr)) {
      object = slot->Put(key, std::move(object), max_age_seconds_, spilled_key);
      if (ABSL_PREDICT_TRUE(object == nullptr)) return;
      put_key = &*spilled_key;
    }
  }
  RawHandle evicted;
  absl::Time deadline = absl::InfiniteFuture();
  {
    absl::MutexLock lock(mutex_);
    // Add a newest entry with this key.
    if (max_age_seconds_ != std::numeric_limits<uint32_t>::max()) {
      deadline = absl::Now() + absl::Seconds(max_age_seconds_);
    }
    if (ABSL_PREDICT_TRUE(cache_ != by_key_.end())) {
      ByKeyEntries& by_key_entries = cache_->second;
      ABSL_DCHECK(!by_key_entries.empty())
          << "Failed invariant of KeyedRecyclingPool: "
             "empty by_key_ value";
      ABSL_DCHECK(by_key_entries.back().object == nullptr)
          << "Failed invariant of KeyedRecyclingPool: "
             "non-nullptr object pointed to by cache_";
      if (ABSL_PREDICT_TRUE(cache_->first == *put_key)) {
        // `cache_` hit. Set the object pointer again, move the entry to the end
        // of `by_age_`, and update its deadline.
        ByKeyEntry& by_key_entry = by_key_entries.back();
        by_key_entry.object = std::move(object);
        by_age_.splice(by_age_.end(), by_age_, by_key_entry.by_age_iter);
        by_key_entry.by_age_iter->deadline = deadline;
        goto done;
      }
      // `cache_` miss. Finish erasing the cached entry.
      by_age_.erase(by_key_entries.back().by_age_iter);
      by_key_entries.pop_back();
      if (by_key_entries.empty()) by_key_.erase(cache_);
    }
    by_age_.emplace_back(*put_key, deadline);
    // Local scope so that `goto done` does not jump into the scope of
    // `by_age_iter`.
    {
      typename ByAge::iterator by_age_iter = by_age_.end();
      --by_age_iter;
      // This invalidates `by_key_` iterators, including `cache_`.
      by_key_[*put_key].emplace_back(std::move(object), by_age_iter);
    }
    if (ABSL_PREDICT_FALSE(by_age_.size() > max_size_)) {
      // Evict the oldest entry.
      const typename ByKey::iterator by_key_iter =
          by_key_.find(by_age_.front().key);
      ABSL_DCHECK(by_key_iter != by_key_.end())
          << "Failed invariant of KeyedRecyclingPool: "
             "a key from by_age_ absent in by_key_";
      ByKeyEntries& by_key_entries = by_key_iter->second;
      ABSL_DCHECK(!by_key_entries.empty())
          << "Failed invariant of KeyedRecyclingPool: "
             "empty by_key_ value";
      ABSL_DCHECK(by_key_entries.front().object != nullptr)
          << "Failed invariant of KeyedRecyclingPool: "
             "nullptr object not pointed to by cache_";
      evicted = std::move(by_key_entries.front().object);
      by_key_entries.pop_front();
      if (by_key_entries.empty()) by_key_.erase(by_key_iter);
      by_age_.pop_front();
    }
  done:
    cache_ = by_key_.end();
    if (by_age_.size() > 1 || deadline == absl::InfiniteFuture()) {
      // No need to schedule cleaning.
      return;
    }
  }
  // Schedule cleaning and destroy `evicted` after releasing `mutex_`.
  cleaner_.Schedule(deadline);
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
bool KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::TryCleanFast(
    absl::Time now) {
  absl::Time deadline;
  {
    absl::MutexLock lock(mutex_);
    if (FindNextExpired(now, deadline) != by_key_.end()) return false;
  }
  cleaner_.Schedule(deadline);
  return true;
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
void KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::Clean(absl::Time now) {
  absl::InlinedVector<RawHandle, 16> evicted;
  absl::Time deadline;
  {
    absl::MutexLock lock(mutex_);
    for (;;) {
      const typename ByKey::iterator by_key_iter =
          FindNextExpired(now, deadline);
      if (by_key_iter == by_key_.end()) break;
      // Evict the oldest entry.
      ByKeyEntries& by_key_entries = by_key_iter->second;
      evicted.push_back(std::move(by_key_entries.front().object));
      by_key_entries.pop_front();
      if (by_key_entries.empty()) by_key_.erase(by_key_iter);
      by_age_.pop_front();
    }
  }
  // Schedule cleaning and destroy `evicted` after releasing `mutex_`.
  cleaner_.Schedule(deadline);
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
typename KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::ByKey::iterator
KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::FindNextExpired(
    absl::Time now, absl::Time& deadline) {
  if (cache_ != by_key_.end()) {
    const ByKeyEntries& by_key_entries = cache_->second;
    ABSL_DCHECK(!by_key_entries.empty())
        << "Failed invariant of KeyedRecyclingPool: "
           "empty by_key_ value";
    ABSL_DCHECK(by_key_entries.back().object == nullptr)
        << "Failed invariant of KeyedRecyclingPool: "
           "non-nullptr object pointed to by cache_";
    ABSL_DCHECK(!by_age_.empty()) << "Failed invariant of KeyedRecyclingPool: "
                                     "non-empty by_key_ with empty by_age_";
    if (by_key_entries.back().by_age_iter == by_age_.begin()) {
      // Finish erasing the cached entry.
      ABSL_DCHECK_EQ(by_key_entries.size(), 1u)
          << "Failed invariant of KeyedRecyclingPool: "
             "by_key_ value not ordered by age";
      by_key_.erase(cache_);
      cache_ = by_key_.end();
      by_age_.pop_front();
    }
  }
  if (by_age_.empty()) {
    // Everything evicted, no need to schedule cleaning.
    deadline = absl::InfiniteFuture();
    return by_key_.end();
  }
  const ByAgeEntry& by_age_entry = by_age_.front();
  if (by_age_entry.deadline > now) {
    // Schedule cleaning for the remaining entries.
    deadline = by_age_entry.deadline;
    return by_key_.end();
  }
  const typename ByKey::iterator by_key_iter = by_key_.find(by_age_entry.key);
  ABSL_DCHECK(by_key_iter != by_key_.end())
      << "Failed invariant of KeyedRecyclingPool: "
         "a key from by_age_ absent in by_key_";
  const ByKeyEntries& by_key_entries = by_key_iter->second;
  ABSL_DCHECK(!by_key_entries.empty())
      << "Failed invariant of KeyedRecyclingPool: "
         "empty by_key_ value";
  ABSL_DCHECK(by_key_entries.front().object != nullptr)
      << "Failed invariant of KeyedRecyclingPool: "
         "nullptr object not pointed to by cache_";
  return by_key_iter;
}

}  // namespace riegeli

#endif  // RIEGELI_BASE_RECYCLING_POOL_H_
