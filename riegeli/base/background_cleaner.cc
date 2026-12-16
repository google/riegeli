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

#include "riegeli/base/background_cleaner.h"

#include <stdint.h>

#include <algorithm>
#include <atomic>
#include <utility>
#include <vector>

#include "absl/base/no_destructor.h"
#include "absl/base/thread_annotations.h"
#include "absl/log/absl_check.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "riegeli/base/parallelism.h"

namespace riegeli {

BackgroundCleaner::Client::~Client() = default;  // Key method.

namespace {

// Clamp timer delays below 365 days so underlying timer implementations with a
// 1-year limit reschedule silently without warnings.
constexpr absl::Duration kMaxTimerDelay = absl::Hours(364 * 24);

}  // namespace

class BackgroundCleaner::Impl {
 public:
  static Impl& global() {
    static absl::NoDestructor<Impl> cleaner;
    return *cleaner;
  }

  Impl() = default;

  Impl(const Impl&) = delete;
  Impl& operator=(const Impl&) = delete;

  void Schedule(Entry* entry, absl::Time deadline) {
    ABSL_DCHECK(deadline != absl::InfiniteFuture())
        << "Failed precondition of BackgroundCleaner::Impl::Schedule(): "
           "infinite future deadline";
    absl::MutexLock lock(mutex_);
    if (entry->deadline <= deadline) {
      // Cleaning is already scheduled with the same or earlier deadline.
      return;
    }

    // Insert or move `entry` to the right place in the list sorted by deadline.
    const bool was_scheduled = entry->deadline != absl::InfiniteFuture();
    Entry* pos = was_scheduled ? entry : &head_;
    while (pos->prev != &head_ && pos->prev->deadline > deadline) {
      pos = pos->prev;
    }
    if (pos != entry) {
      if (was_scheduled) Unlink(entry);
      InsertBefore(pos, entry);
    }
    entry->deadline = deadline;
    entry->deadline_ns.store(DeadlineToUpperBoundNanos(deadline),
                             std::memory_order_release);

    if (head_.next != entry || current_entry_ != nullptr) return;
    ScheduleTimer();
  }

  void Cancel(Entry* entry) {
    absl::MutexLock lock(mutex_);
    WaitUntilNotCleaning(entry);
    if (entry->deadline != absl::InfiniteFuture()) {
      Unlink(entry);
      entry->deadline = absl::InfiniteFuture();
      entry->deadline_ns.store(Entry::kIdle, std::memory_order_release);
    }
    ABSL_DCHECK_EQ(entry->deadline_ns.load(std::memory_order_relaxed),
                   Entry::kIdle)
        << "Failed invariant of BackgroundCleaner: idle entry not kIdle";
  }

 private:
  // Runs on a timer thread. Handles `Client::TryCleanFast()` inline and
  // dispatches remaining due cleanings to a thread pool worker via
  // `RunTimerCleaning()`.
  void TimerCallback(absl::Time deadline) ABSL_LOCKS_EXCLUDED(mutex_) {
    absl::Time now;
    Client* client = nullptr;
    {
      absl::MutexLock lock(mutex_);
      EraseScheduledTimer(deadline);
      if (current_entry_ == nullptr && head_.next != &head_) {
        now = absl::Now();
        client = TakeNextDueClient(now);
      }
    }
    while (client != nullptr) {
      if (!client->TryCleanFast(now)) {
        // Leave `current_entry_` set for `RunTimerCleaning()` to clear, so
        // `Cancel()` waits and no redundant timer is scheduled.
        current_client_ = client;
        current_now_ = now;
        parallelism_internal::Schedule([this] { RunTimerCleaning(); });
        return;
      }
      absl::MutexLock lock(mutex_);
      FinishCleaning();
      client = TakeNextDueClient(now);
    }
  }

  // Runs on a thread pool worker thread. Assumes the caller already set
  // `current_entry_`, `current_client_`, and `current_now_`, and clears
  // `current_entry_` before returning. Calls `Client::Clean()` directly for
  // subsequent due entries without `Client::TryCleanFast()` because a worker
  // thread is already running.
  void RunTimerCleaning() ABSL_LOCKS_EXCLUDED(mutex_) {
    Client* client = current_client_;
    absl::Time now = current_now_;
    do {
      client->Clean(now);
      absl::MutexLock lock(mutex_);
      FinishCleaning();
      if (head_.next == &head_) return;
      now = absl::Now();
      client = TakeNextDueClient(now);
    } while (client != nullptr);
  }

  // If the earliest pending entry is due at `now`, starts cleaning it and
  // returns its `Client`. Otherwise arms a timer if any pending entry remains
  // and returns `nullptr`.
  Client* TakeNextDueClient(absl::Time now)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    if (head_.next == &head_) return nullptr;
    if (head_.next->deadline > now) {
      // An earlier entry was cancelled or finished cleaning, the timer fired
      // slightly early, or the deadline was clamped to `kMaxTimerDelay`. Arm a
      // timer if no earlier one is already scheduled.
      ScheduleTimer(now);
      return nullptr;
    }
    Entry* const entry = head_.next;
    StartCleaning(entry);
    return entry->client;
  }

  // If a new timer is needed for the earliest pending entry, records its
  // deadline in `scheduled_timers_` and schedules `TimerCallback()`.
  void ScheduleTimer(absl::Time now = absl::InfinitePast())
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    ABSL_DCHECK(current_entry_ == nullptr)
        << "Failed precondition of BackgroundCleaner::Impl::ScheduleTimer(): "
           "cleaning in progress";
    ABSL_DCHECK(head_.next != &head_)
        << "Failed precondition of BackgroundCleaner::Impl::ScheduleTimer(): "
           "no pending entry";
    if (!scheduled_timers_.empty() &&
        head_.next->deadline >= scheduled_timers_.back()) {
      return;
    }
    absl::Time deadline = head_.next->deadline;
    if (deadline > max_timer_deadline_) {
      if (now == absl::InfinitePast()) now = absl::Now();
      max_timer_deadline_ = now + kMaxTimerDelay;
      deadline = std::min(deadline, max_timer_deadline_);
    }
    // Because `deadline <= head_.next->deadline < scheduled_timers_.back()`,
    // `scheduled_timers_` stays strictly descending without duplicates.
    scheduled_timers_.push_back(deadline);
    // Capture only `deadline` so the lambda fits in `absl::AnyInvocable`'s
    // inline storage.
    parallelism_internal::ScheduleAt(
        deadline, [deadline] { Impl::global().TimerCallback(deadline); });
  }

  void EraseScheduledTimer(absl::Time deadline)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    // Scan from the back because `scheduled_timers_` has the earliest deadline
    // at `back()` and timers normally fire in chronological order, so
    // `deadline` is usually at or near `back()` and `erase()` rarely shifts
    // elements.
    auto iter = scheduled_timers_.end();
    do {
      ABSL_DCHECK(iter != scheduled_timers_.begin())
          << "Failed invariant of BackgroundCleaner: scheduled timer not found";
      --iter;
    } while (*iter != deadline);
    scheduled_timers_.erase(iter);
  }

  // Invariant under `mutex_` for every `Entry`:
  //  * Pending (`deadline != absl::InfiniteFuture()`): linked in `head_` and
  //    `deadline_ns == DeadlineToUpperBoundNanos(deadline)`.
  //  * Cleaning (`current_entry_ == entry` and
  //    `deadline == absl::InfiniteFuture()`): unlinked and
  //    `deadline_ns == Entry::kActiveNoFastPath`.
  //  * Idle (neither): unlinked and `deadline_ns == Entry::kIdle`.
  void StartCleaning(Entry* entry) ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    ABSL_DCHECK(current_entry_ == nullptr)
        << "Failed precondition of BackgroundCleaner::Impl::StartCleaning(): "
           "entry already being cleaned";
    Unlink(entry);
    entry->deadline = absl::InfiniteFuture();
    entry->deadline_ns.store(Entry::kActiveNoFastPath,
                             std::memory_order_release);
    current_entry_ = entry;
  }

  void FinishCleaning() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    ABSL_DCHECK(current_entry_ != nullptr)
        << "Failed precondition of BackgroundCleaner::Impl::FinishCleaning(): "
           "no entry being cleaned";
    Entry* const entry = std::exchange(current_entry_, nullptr);
    if (entry->deadline == absl::InfiniteFuture()) {
      entry->deadline_ns.store(Entry::kIdle, std::memory_order_release);
    }
  }

  // Waits until this entry is not being cleaned.
  void WaitUntilNotCleaning(Entry* entry)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    struct Args {
      Entry** current_entry;
      Entry* entry_to_wait_for;
    };
    Args args{&current_entry_, entry};
    mutex_.Await(absl::Condition(
        +[](Args* args) {
          return *args->current_entry != args->entry_to_wait_for;
        },
        &args));
  }

  static void InsertBefore(Entry* pos, Entry* entry) {
    entry->prev = pos->prev;
    entry->next = pos;
    pos->prev->next = entry;
    pos->prev = entry;
  }

  static void Unlink(Entry* entry) {
    entry->prev->next = entry->next;
    entry->next->prev = entry->prev;
    entry->prev = nullptr;
    entry->next = nullptr;
  }

  static int64_t DeadlineToUpperBoundNanos(absl::Time deadline) {
    if (deadline >= absl::FromUnixNanos(Entry::kActiveNoFastPath)) {
      return Entry::kActiveNoFastPath;
    }
    const int64_t ns = absl::ToUnixNanos(deadline);
    // `ToUnixNanos()` floors to 1 ns while `absl::Time` has 0.25 ns precision,
    // so round up if `deadline` has a sub-nanosecond fraction.
    return absl::FromUnixNanos(ns) < deadline ? ns + 1 : ns;
  }

  absl::Mutex mutex_;
  // Circular doubly-linked list of entries with pending cleaning with `head_`
  // as the sentinel, sorted by their `deadline` which is never
  // `absl::InfiniteFuture()`.
  Entry head_ ABSL_GUARDED_BY(mutex_);
  // If not `nullptr`, this entry is currently being cleaned (or a cleaning task
  // is scheduled and will arm the next timer before clearing it). This is used
  // to avoid a race between `Cancel()` and cleaning.
  Entry* current_entry_ ABSL_GUARDED_BY(mutex_) = nullptr;
  // Deadlines of live `ScheduleAt()` timers in strictly descending order
  // (earliest at `back()`), so a new timer is only scheduled when needed
  // earlier than all existing ones.
  std::vector<absl::Time> scheduled_timers_ ABSL_GUARDED_BY(mutex_);
  // Cached upper bound on scheduled timer deadlines (`now + kMaxTimerDelay`),
  // refreshed lazily when a deadline exceeds it so normal `Schedule()` calls do
  // not need to call `absl::Now()`.
  absl::Time max_timer_deadline_ ABSL_GUARDED_BY(mutex_) = absl::InfinitePast();
  // Arguments for the first iteration of `RunTimerCleaning()`, stored here so
  // the scheduled lambda captures only `this` and fits in
  // `absl::AnyInvocable`'s inline storage. Written in `TimerCallback()` while
  // `current_entry_ != nullptr` before scheduling `RunTimerCleaning()`, and
  // read in `RunTimerCleaning()` before `FinishCleaning()` clears
  // `current_entry_`.
  Client* current_client_ = nullptr;
  absl::Time current_now_;
};

void BackgroundCleaner::ScheduleSlow(absl::Time deadline) {
  Impl::global().Schedule(&entry_, deadline);
}

void BackgroundCleaner::CancelSlow() { Impl::global().Cancel(&entry_); }

}  // namespace riegeli
