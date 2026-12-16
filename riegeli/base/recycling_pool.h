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

namespace recycling_pool_internal {
class RecyclingPoolOptionsKey;
}  // namespace recycling_pool_internal

// Options for `RecyclingPool` and `KeyedRecyclingPool`.
class RecyclingPoolOptions {
 public:
  RecyclingPoolOptions() noexcept
      : max_size_(uint32_t{kDefaultMaxSize}),
        per_cpu_cache_(1),
        has_max_size_(0),
        has_per_cpu_cache_(0) {}

  RecyclingPoolOptions(const RecyclingPoolOptions& that) = default;
  RecyclingPoolOptions& operator=(const RecyclingPoolOptions& that) = default;

  // Maximum number of objects to keep in a pool.
  //
  // If `std::nullopt`, the shared pool keeps up to `kDefaultMaxSize` (16)
  // objects, and per-CPU caching is enabled unless `set_per_cpu_cache(false)`
  // is called.
  //
  // If not `std::nullopt`, per-CPU caching is disabled unless
  // `set_per_cpu_cache(true)` is called, so that all cached objects stay within
  // `max_size()`.
  //
  // 0 effectively disables the pool: objects are destroyed immediately.
  //
  // Default: `std::nullopt`.
  static constexpr size_t kDefaultMaxSize = 16;
  RecyclingPoolOptions& set_max_size(std::optional<size_t> max_size) &
      ABSL_ATTRIBUTE_LIFETIME_BOUND {
    if (max_size == std::nullopt) {
      max_size_ = uint32_t{kDefaultMaxSize};
      has_max_size_ = 0;
      if (has_per_cpu_cache_ == 0) per_cpu_cache_ = 1;
    } else {
      max_size_ = UnsignedMin(*max_size, kMaxMaxSize);
      has_max_size_ = 1;
      if (has_per_cpu_cache_ == 0) per_cpu_cache_ = 0;
    }
    return *this;
  }
  RecyclingPoolOptions&& set_max_size(std::optional<size_t> max_size) &&
      ABSL_ATTRIBUTE_LIFETIME_BOUND {
    return std::move(set_max_size(max_size));
  }
  std::optional<size_t> max_size() const {
    if (has_max_size_ == 0) return std::nullopt;
    return max_size_;
  }

  // Maximum time for keeping an object in a pool. Objects idling for more than
  // this will be evicted in a background thread.
  //
  // For per-CPU cache slots, objects are evicted after `max_age() / 2` to
  // `max_age()` of idleness, which avoids calling `absl::Now()` on
  // steady-state recycling. Spilling an object from a per-CPU slot into the
  // shared pool starts a fresh `max_age()` period there.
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

  // If `true`, the pool may additionally cache up to 1 idle object per active
  // CPU (when `max_size() != 0` and `max_age() > absl::ZeroDuration()`),
  // reducing mutex contention on the shared pool.
  //
  // If `false`, all cached objects stay in the shared pool.
  //
  // If `std::nullopt`, behaves as `true` when `max_size() == std::nullopt`,
  // `false` otherwise.
  //
  // Per-CPU caching is currently not implemented in open sourced Riegeli,
  // so this option currently has no effect.
  //
  // Default: `std::nullopt`.
  RecyclingPoolOptions& set_per_cpu_cache(std::optional<bool> per_cpu_cache) &
      ABSL_ATTRIBUTE_LIFETIME_BOUND {
    if (per_cpu_cache == std::nullopt) {
      per_cpu_cache_ = has_max_size_ == 0 ? 1 : 0;
      has_per_cpu_cache_ = 0;
    } else {
      per_cpu_cache_ = *per_cpu_cache ? 1 : 0;
      has_per_cpu_cache_ = 1;
    }
    return *this;
  }
  RecyclingPoolOptions&& set_per_cpu_cache(std::optional<bool> per_cpu_cache) &&
      ABSL_ATTRIBUTE_LIFETIME_BOUND {
    return std::move(set_per_cpu_cache(per_cpu_cache));
  }
  std::optional<bool> per_cpu_cache() const {
    if (has_per_cpu_cache_ == 0) return std::nullopt;
    return per_cpu_cache_ != 0;
  }

 private:
  // For `max_size_`, `per_cpu_cache_`, and `max_age_seconds_`.
  friend class recycling_pool_internal::RecyclingPoolOptionsKey;
  // For `max_size_`, `per_cpu_cache_`, and `max_age_seconds_`.
  template <typename T, typename Deleter, typename ShouldRecycle>
  friend class RecyclingPool;
  // For `max_size_`, `per_cpu_cache_`, and `max_age_seconds_`.
  template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
  friend class KeyedRecyclingPool;

  static constexpr uint32_t kMaxMaxSize = (uint32_t{1} << 29) - 1;
  static constexpr uint32_t kDefaultMaxAgeSeconds =
      60;  // `AgeToSeconds(kDefaultMaxAge)`

  static uint32_t AgeToSeconds(absl::Duration age);  // Round up.

  bool is_default() const {
    return max_size_ == uint32_t{kDefaultMaxSize} && per_cpu_cache_ != 0 &&
           max_age_seconds_ == kDefaultMaxAgeSeconds;
  }

  // Effective `max_size` (`kDefaultMaxSize` when `has_max_size_ == 0`).
  // Use `uint32_t` bit-fields instead of `size_t` and separate `bool`s to
  // keep the object size at 8 bytes across compilers (including MSVC).
  uint32_t max_size_ : 29;
  // Effective `per_cpu_cache` (`has_max_size_ == 0` when
  // `has_per_cpu_cache_ == 0`).
  uint32_t per_cpu_cache_ : 1;
  // 0 means `max_size()` is `std::nullopt`, 1 means explicitly set.
  uint32_t has_max_size_ : 1;
  // 0 means `per_cpu_cache()` is `std::nullopt`, 1 means explicitly set.
  uint32_t has_per_cpu_cache_ : 1;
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
        ring_buffer_by_age_(options.max_size_) {}

  RecyclingPool(const RecyclingPool&) = delete;
  RecyclingPool& operator=(const RecyclingPool&) = delete;

  // Returns a default global pool specific to template parameters of
  // `RecyclingPool` and `options`.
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
  struct Entry {
    RawHandle object;
    absl::Time deadline;
  };

  uint32_t max_age_seconds_;
  absl::Mutex mutex_;
  // All objects, ordered by age (older to newer).
  uint32_t ring_buffer_end_ ABSL_GUARDED_BY(mutex_) = 0;
  uint32_t ring_buffer_size_ ABSL_GUARDED_BY(mutex_) = 0;
  // `ABSL_GUARDED_BY(mutex_)` for elements but not for `size()`.
  std::vector<Entry> ring_buffer_by_age_;
  // Declared after other shared-pool members so that its destructor cancels
  // cleaning before they are destroyed.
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

  // Finishes erasing `cached_entry_` and resets it to `by_key_.end()`.
  //
  // Precondition: `cached_entry_ != by_key_.end()`
  void EraseCachedEntry() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Removes `cached_entry_` if it is at the front of `by_age_`. If the oldest
  // remaining entry has expired (`deadline <= now`), returns its `by_key_`
  // iterator. Otherwise sets `deadline` to the next remaining deadline (or
  // `absl::InfiniteFuture()` if `by_age_` is empty) and returns
  // `by_key_.end()`.
  typename ByKey::iterator FindNextExpired(absl::Time now, absl::Time& deadline)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  // Inserts a non-null recyclable `object` into the shared pool.
  void PutIntoSharedPool(const Key& key, RawHandle object)
      ABSL_LOCKS_EXCLUDED(mutex_);

  uint32_t max_size_;
  uint32_t max_age_seconds_;
  absl::Mutex mutex_;
  // The key of each object, ordered by the age of the object (older to
  // newer).
  ByAge by_age_ ABSL_GUARDED_BY(mutex_);
  // Objects grouped by their keys. Within each map value the list of objects is
  // non-empty and is ordered by their age (older to newer). Each object is
  // associated with the matching `by_age_` iterator.
  ByKey by_key_ ABSL_GUARDED_BY(mutex_);
  // Optimization for `Get()` followed by `Put()` with a matching key.
  // If `cached_entry_ != by_key_.end()`, then
  // `cached_entry_->second.back().object` was replaced with `nullptr` instead
  // of erasing the corresponding entries, to avoid allocating them again if a
  // matching object is put again.
  typename ByKey::iterator cached_entry_ ABSL_GUARDED_BY(mutex_) =
      by_key_.end();
  // Declared after other shared-pool members so that its destructor cancels
  // cleaning before they are destroyed.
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

class RecyclingPoolOptionsKey : public WithEqual<RecyclingPoolOptionsKey> {
 public:
  explicit RecyclingPoolOptionsKey(RecyclingPoolOptions options)
      : key_(PackKey(options)) {}

  friend bool operator==(const RecyclingPoolOptionsKey& a,
                         const RecyclingPoolOptionsKey& b) {
    return a.key_ == b.key_;
  }

  template <typename HashState>
  friend HashState AbslHashValue(HashState hash_state,
                                 const RecyclingPoolOptionsKey& self) {
    return HashState::combine(std::move(hash_state), self.key_);
  }

 private:
  static uint64_t PackKey(RecyclingPoolOptions options) {
    // Keep `per_cpu_cache_` at bit 29 to match `RecyclingPoolOptions` so the
    // compiler folds packing into a mask of the 64-bit representation.
    uint32_t low = options.max_size_ | (uint32_t{options.per_cpu_cache_} << 29);
    if (options.max_size_ == 0 || options.max_age_seconds_ == 0) {
      // Per-CPU caching is inactive when `max_size == 0` or `max_age == 0`.
      low &= ~(uint32_t{1} << 29);
    }
    return (uint64_t{options.max_age_seconds_} << 32) | low;
  }

  // Bit-packed `(max_age_seconds << 32) | (per_cpu_cache << 29) | max_size`.
  uint64_t key_;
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
      RecyclingPool pool;
    };
    static absl::NoDestructor<DefaultPool> default_pool;
    return default_pool->pool;
  }
  class alignas(ABSL_CACHELINE_SIZE) Pools {
   public:
    RecyclingPool& GetPool(RecyclingPoolOptions options) {
      std::pair<const recycling_pool_internal::RecyclingPoolOptionsKey,
                RecyclingPool>* cached = cache_.load(std::memory_order_acquire);
      const recycling_pool_internal::RecyclingPoolOptionsKey options_key(
          options);
      if (ABSL_PREDICT_FALSE(cached == nullptr ||
                             cached->first != options_key)) {
        absl::MutexLock lock(mutex_);
        const auto iter = pools_.try_emplace(options_key, options).first;
        cached = &*iter;
        cache_.store(cached, std::memory_order_release);
      }
      return cached->second;
    }

   private:
    // If not `nullptr`, points to the most recently returned node from
    // `pools_`.
    std::atomic<std::pair<
        const recycling_pool_internal::RecyclingPoolOptionsKey, RecyclingPool>*>
        cache_{nullptr};
    absl::Mutex mutex_;
    // Pointer stability required for `GetPool()`, node stability required for
    // `cache_`.
    absl::node_hash_map<recycling_pool_internal::RecyclingPoolOptionsKey,
                        RecyclingPool>
        pools_ ABSL_GUARDED_BY(mutex_);
  };

  static absl::NoDestructor<Pools> pools;
  return pools->GetPool(options);
}

template <typename T, typename Deleter, typename ShouldRecycle>
void RecyclingPool<T, Deleter, ShouldRecycle>::Clear() {
  cleaner_.Cancel();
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
      KeyedRecyclingPool pool;
    };
    static absl::NoDestructor<DefaultPool> default_pool;
    return default_pool->pool;
  }
  class alignas(ABSL_CACHELINE_SIZE) Pools {
   public:
    KeyedRecyclingPool& GetPool(RecyclingPoolOptions options) {
      std::pair<const recycling_pool_internal::RecyclingPoolOptionsKey,
                KeyedRecyclingPool>* cached =
          cache_.load(std::memory_order_acquire);
      const recycling_pool_internal::RecyclingPoolOptionsKey options_key(
          options);
      if (ABSL_PREDICT_FALSE(cached == nullptr ||
                             cached->first != options_key)) {
        absl::MutexLock lock(mutex_);
        const auto iter = pools_.try_emplace(options_key, options).first;
        cached = &*iter;
        cache_.store(cached, std::memory_order_release);
      }
      return cached->second;
    }

   private:
    // If not `nullptr`, points to the most recently returned node from
    // `pools_`.
    std::atomic<
        std::pair<const recycling_pool_internal::RecyclingPoolOptionsKey,
                  KeyedRecyclingPool>*>
        cache_{nullptr};
    absl::Mutex mutex_;
    // Pointer stability required for `GetPool()`, node stability required for
    // `cache_`.
    absl::node_hash_map<recycling_pool_internal::RecyclingPoolOptionsKey,
                        KeyedRecyclingPool>
        pools_ ABSL_GUARDED_BY(mutex_);
  };

  static absl::NoDestructor<Pools> pools;
  return pools->GetPool(options);
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
void KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::Clear() {
  cleaner_.Cancel();
  ByAge evicted_by_age;
  ByKey evicted_by_key;
  absl::MutexLock lock(mutex_);
  evicted_by_age = std::exchange(by_age_, ByAge());
  evicted_by_key = std::exchange(by_key_, ByKey());
  cached_entry_ = by_key_.end();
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
  {
    absl::MutexLock lock(mutex_);
    if (cached_entry_ != by_key_.end()) EraseCachedEntry();
    const typename ByKey::iterator by_key_iter = by_key_.find(key);
    if (ABSL_PREDICT_TRUE(by_key_iter != by_key_.end())) {
      // Return the newest entry with this key.
      ByKeyEntries& by_key_entries = by_key_iter->second;
      ABSL_DCHECK(!by_key_entries.empty())
          << "Failed invariant of KeyedRecyclingPool: "
             "empty by_key_ value";
      ABSL_DCHECK(by_key_entries.back().object != nullptr)
          << "Failed invariant of KeyedRecyclingPool: "
             "nullptr object not pointed to by cached_entry_";
      returned = std::move(by_key_entries.back().object);
    }
    cached_entry_ = by_key_iter;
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
  PutIntoSharedPool(key, std::move(object));
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
void KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::PutIntoSharedPool(
    const Key& key, RawHandle object) {
  ABSL_DCHECK_GT(max_size_, 0u)
      << "Failed precondition of KeyedRecyclingPool::PutIntoSharedPool(): "
         "zero max_size";
  ABSL_DCHECK(object != nullptr)
      << "Failed precondition of KeyedRecyclingPool::PutIntoSharedPool(): "
         "null object";
  RawHandle evicted;
  absl::Time deadline = absl::InfiniteFuture();
  {
    absl::MutexLock lock(mutex_);
    // Add a newest entry with this key.
    if (max_age_seconds_ != std::numeric_limits<uint32_t>::max()) {
      deadline = absl::Now() + absl::Seconds(max_age_seconds_);
    }
    if (cached_entry_ != by_key_.end() && cached_entry_->first == key) {
      // `cached_entry_` hit. Set the object pointer again, move the entry to
      // the end of `by_age_`, and update its deadline.
      ByKeyEntries& by_key_entries = cached_entry_->second;
      ABSL_DCHECK(!by_key_entries.empty())
          << "Failed invariant of KeyedRecyclingPool: "
             "empty by_key_ value";
      ByKeyEntry& by_key_entry = by_key_entries.back();
      ABSL_DCHECK(by_key_entry.object == nullptr)
          << "Failed invariant of KeyedRecyclingPool: "
             "non-nullptr object pointed to by cached_entry_";
      by_key_entry.object = std::move(object);
      by_age_.splice(by_age_.end(), by_age_, by_key_entry.by_age_iter);
      by_key_entry.by_age_iter->deadline = deadline;
    } else {
      if (cached_entry_ != by_key_.end()) {
        // `cached_entry_` miss. Finish erasing it before inserting.
        EraseCachedEntry();
      }
      by_age_.emplace_back(key, deadline);
      typename ByAge::iterator by_age_iter = by_age_.end();
      --by_age_iter;
      // This invalidates `by_key_` iterators, including `cached_entry_`.
      by_key_[key].emplace_back(std::move(object), by_age_iter);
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
               "nullptr object not pointed to by cached_entry_";
        evicted = std::move(by_key_entries.front().object);
        by_key_entries.pop_front();
        if (by_key_entries.empty()) by_key_.erase(by_key_iter);
        by_age_.pop_front();
      }
    }
    cached_entry_ = by_key_.end();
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
void KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::EraseCachedEntry() {
  ABSL_DCHECK(cached_entry_ != by_key_.end())
      << "Failed precondition of KeyedRecyclingPool::EraseCachedEntry(): "
         "no cached entry";
  ByKeyEntries& by_key_entries = cached_entry_->second;
  ABSL_DCHECK(!by_key_entries.empty())
      << "Failed invariant of KeyedRecyclingPool: "
         "empty by_key_ value";
  ABSL_DCHECK(by_key_entries.back().object == nullptr)
      << "Failed invariant of KeyedRecyclingPool: "
         "non-nullptr object pointed to by cached_entry_";
  by_age_.erase(by_key_entries.back().by_age_iter);
  by_key_entries.pop_back();
  if (by_key_entries.empty()) by_key_.erase(cached_entry_);
  cached_entry_ = by_key_.end();
}

template <typename T, typename Key, typename Deleter, typename ShouldRecycle>
typename KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::ByKey::iterator
KeyedRecyclingPool<T, Key, Deleter, ShouldRecycle>::FindNextExpired(
    absl::Time now, absl::Time& deadline) {
  if (cached_entry_ != by_key_.end()) {
    const ByKeyEntries& by_key_entries = cached_entry_->second;
    ABSL_DCHECK(!by_key_entries.empty())
        << "Failed invariant of KeyedRecyclingPool: "
           "empty by_key_ value";
    ABSL_DCHECK(by_key_entries.back().object == nullptr)
        << "Failed invariant of KeyedRecyclingPool: "
           "non-nullptr object pointed to by cached_entry_";
    ABSL_DCHECK(!by_age_.empty()) << "Failed invariant of KeyedRecyclingPool: "
                                     "non-empty by_key_ with empty by_age_";
    if (by_key_entries.back().by_age_iter == by_age_.begin()) {
      // Finish erasing `cached_entry_`.
      ABSL_DCHECK_EQ(by_key_entries.size(), 1u)
          << "Failed invariant of KeyedRecyclingPool: "
             "by_key_ value not ordered by age";
      by_key_.erase(cached_entry_);
      cached_entry_ = by_key_.end();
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
         "nullptr object not pointed to by cached_entry_";
  return by_key_iter;
}

}  // namespace riegeli

#endif  // RIEGELI_BASE_RECYCLING_POOL_H_
