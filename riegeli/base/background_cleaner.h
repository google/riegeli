// Copyright 2023 Google LLC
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

#ifndef RIEGELI_BASE_BACKGROUND_CLEANER_H_
#define RIEGELI_BASE_BACKGROUND_CLEANER_H_

#include <stdint.h>

#include <atomic>
#include <limits>

#include "absl/log/absl_check.h"
#include "absl/time/time.h"

namespace riegeli {

// Manages background cleaning of a `Client` object, invoking `Client::Clean()`
// from a background thread when a scheduled deadline arrives.
class BackgroundCleaner {
 public:
  // Interface for objects cleaned by `BackgroundCleaner`.
  class Client {
   protected:
    friend class BackgroundCleaner;  // For `Clean()` and `TryCleanFast()`.

    virtual ~Client();

    // Optional fast path of `Clean()` that `BackgroundCleaner` may call before
    // `Clean()`.
    //
    // It must be lightweight and non-blocking, so it can be run in contexts
    // requiring those properties (for example on a timer callback thread,
    // avoiding dispatch to a worker thread). Returning `true` indicates
    // cleaning is complete (for example when nothing has expired yet and the
    // next cleaning has been scheduled if needed), skipping `Clean()`.
    // Returning `false` falls back to `Clean()`.
    //
    // `TryCleanFast()` is not guaranteed to be called: when already running on
    // a background worker thread, `BackgroundCleaner` calls `Clean()` directly,
    // so `Clean()` must handle all cases on its own.
    //
    // `now` is passed as a parameter so that there is no need to call
    // `absl::Now()` again if that time is needed to decide what to clean.
    virtual bool TryCleanFast(absl::Time /*now*/) { return false; }

    // Called from a background thread when a scheduled deadline arrives.
    //
    // `now` is passed as a parameter so that there is no need to call
    // `absl::Now()` again if that time is needed to decide what to clean.
    virtual void Clean(absl::Time now) = 0;
  };

  explicit BackgroundCleaner(Client* client) : entry_(client) {
    ABSL_DCHECK(client != nullptr)
        << "Failed precondition of BackgroundCleaner::BackgroundCleaner(): "
           "null client";
  }

  BackgroundCleaner(const BackgroundCleaner&) = delete;
  BackgroundCleaner& operator=(const BackgroundCleaner&) = delete;

  // Calls `Cancel()`. Call `Cancel()` earlier if state used by
  // `Client::Clean()` or `Client::TryCleanFast()` would be destroyed before the
  // `BackgroundCleaner`.
  ~BackgroundCleaner() { Cancel(); }

  // Schedules cleaning at `deadline`.
  //
  // If `deadline` is `absl::InfiniteFuture()`, cleaning will never happen.
  // If `deadline` is in the past, cleaning will be scheduled immediately.
  //
  // If `Schedule()` is called again with a pending cleaning, its deadline can
  // be reduced, but extending the deadline has no effect.
  //
  // Thread safe with respect to other `Schedule()` and `Cancel()` calls.
  // Callers must synchronize shared state read by `Client::Clean()` or
  // `Client::TryCleanFast()` with their own mutex; `Schedule()` may skip
  // locking when an earlier cleaning is already pending.
  void Schedule(absl::Time deadline);

  // Cancels any pending cleaning and waits for any cleaning currently in
  // progress.
  //
  // This might block if cleaning is running or will run soon, so this must not
  // be called under a mutex needed for cleaning, nor from inside
  // `Client::Clean()` or `Client::TryCleanFast()`.
  //
  // Thread safe with respect to `Schedule()` and other `Cancel()` calls.
  void Cancel();

 private:
  struct Entry {
    // Sentinel values for `deadline_ns`:
    //  * `kIdle`: entry is neither in the pending list nor being cleaned;
    //    `Cancel()` skips locking and `Schedule()` takes `ScheduleSlow()`.
    //  * `kActiveNoFastPath`: entry is being cleaned, or is pending with a
    //    deadline >= `kActiveNoFastPath` Unix nanoseconds; both `Schedule()`
    //    and `Cancel()` take the slow path.
    //  * Any smaller value `ns`: entry is in the pending list with
    //    `deadline <= absl::FromUnixNanos(ns)`; `Schedule()` skips locking when
    //    `absl::FromUnixNanos(ns) <= deadline`, and `Cancel()` takes the slow
    //    path.
    static constexpr int64_t kIdle = std::numeric_limits<int64_t>::max();
    static constexpr int64_t kActiveNoFastPath = kIdle - 1;

    Entry() = default;

    explicit Entry(Client* client)
        : prev(nullptr), next(nullptr), client(client) {}

    Entry(const Entry&) = delete;
    Entry& operator=(const Entry&) = delete;

    // Intrusive list links for the global list of pending cleanings, or
    // `nullptr` when unlinked (the sentinel node starts linked to itself).
    Entry* prev = this;
    Entry* next = this;
    Client* client = nullptr;
    // Upper bound on `deadline` in Unix nanoseconds, `kActiveNoFastPath`, or
    // `kIdle`. Combining active state and deadline into one atomic ensures a
    // fast-path `Schedule()` followed by `Cancel()` cannot observe a stale idle
    // state.
    std::atomic<int64_t> deadline_ns{kIdle};
    // Scheduled cleaning deadline, or `absl::InfiniteFuture()` when not in the
    // pending list (either idle or currently being cleaned).
    absl::Time deadline = absl::InfiniteFuture();
  };

  class Impl;

  void ScheduleSlow(absl::Time deadline);
  void CancelSlow();

  Entry entry_;
};

// Implementation details follow.

inline void BackgroundCleaner::Schedule(absl::Time deadline) {
  if (deadline == absl::InfiniteFuture()) return;
  // `memory_order_acquire` preserves cross-thread ordering so a `Cancel()`
  // synchronized after a fast-path `Schedule()` cannot observe a stale `kIdle`.
  const int64_t stored_ns = entry_.deadline_ns.load(std::memory_order_acquire);
  if (stored_ns < Entry::kActiveNoFastPath &&
      absl::FromUnixNanos(stored_ns) <= deadline) {
    return;
  }
  ScheduleSlow(deadline);
}

inline void BackgroundCleaner::Cancel() {
  // `memory_order_acquire` pairs with the release stores in `FinishCleaning()`
  // and `Cancel()` so any completed cleaning happens-before returning.
  if (entry_.deadline_ns.load(std::memory_order_acquire) == Entry::kIdle) {
    return;
  }
  CancelSlow();
}

}  // namespace riegeli

#endif  // RIEGELI_BASE_BACKGROUND_CLEANER_H_
