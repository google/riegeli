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

#include <atomic>
#include <utility>

#include "absl/base/no_destructor.h"
#include "absl/base/thread_annotations.h"
#include "absl/log/absl_check.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "riegeli/base/parallelism.h"

namespace riegeli {

BackgroundCleaner::Client::~Client() = default;  // Key method.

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
    entry->active.store(true, std::memory_order_release);

    if (head_.next == entry) deadline_reduced_ = true;
    // Start a background thread if needed.
    if (background_thread_running_) return;
    background_thread_running_ = true;
    parallelism_internal::Schedule([this] { BackgroundThread(); });
  }

  void Cancel(Entry* entry) {
    absl::MutexLock lock(mutex_);
    WaitUntilNotCleaning(entry);
    if (entry->deadline != absl::InfiniteFuture()) {
      Unlink(entry);
      entry->deadline = absl::InfiniteFuture();
      entry->active.store(false, std::memory_order_release);
    }
    ABSL_DCHECK(!entry->active.load(std::memory_order_relaxed))
        << "Failed invariant of BackgroundCleaner: idle entry marked active";
  }

 private:
  void BackgroundThread() ABSL_LOCKS_EXCLUDED(mutex_) {
    absl::Time now;
    const auto wait_for_next =
        [this, &now]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) -> Client* {
      for (;;) {
        if (head_.next == &head_) {
          background_thread_running_ = false;
          return nullptr;
        }
        now = absl::Now();
        if (head_.next->deadline <= now) break;
        // Wait until the next deadline.
        deadline_reduced_ = false;
        mutex_.AwaitWithDeadline(absl::Condition(&deadline_reduced_),
                                 head_.next->deadline);
      }
      Entry* const entry = head_.next;
      Unlink(entry);
      entry->deadline = absl::InfiniteFuture();
      current_entry_ = entry;
      return entry->client;
    };

    Client* client;
    {
      absl::MutexLock lock(mutex_);
      ABSL_DCHECK(background_thread_running_)
          << "Failed precondition of "
             "BackgroundCleaner::Impl::BackgroundThread(): "
             "background thread not claimed";
      ABSL_DCHECK(current_entry_ == nullptr)
          << "Failed precondition of "
             "BackgroundCleaner::Impl::BackgroundThread(): "
             "entry already being cleaned";
      client = wait_for_next();
    }
    while (client != nullptr) {
      client->Clean(now);
      absl::MutexLock lock(mutex_);
      FinishCleaning();
      client = wait_for_next();
    }
  }

  void FinishCleaning() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    ABSL_DCHECK(current_entry_ != nullptr)
        << "Failed precondition of BackgroundCleaner::Impl::FinishCleaning(): "
           "no entry being cleaned";
    Entry* const entry = std::exchange(current_entry_, nullptr);
    if (entry->deadline == absl::InfiniteFuture()) {
      entry->active.store(false, std::memory_order_release);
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

  absl::Mutex mutex_;
  // Circular doubly-linked list of entries with pending cleaning with `head_`
  // as the sentinel, sorted by their `deadline` which is never
  // `absl::InfiniteFuture()`.
  Entry head_ ABSL_GUARDED_BY(mutex_);
  // If not `nullptr`, this entry is currently being cleaned. This is used to
  // avoid a race between `Cancel()` and cleaning.
  Entry* current_entry_ ABSL_GUARDED_BY(mutex_) = nullptr;
  // If `true`, the next deadline might have been reduced since the background
  // thread started waiting for it. This wakes up the thread and lets it recheck
  // the next deadline.
  bool deadline_reduced_ ABSL_GUARDED_BY(mutex_) = false;
  // If `true`, the background thread is active.
  bool background_thread_running_ ABSL_GUARDED_BY(mutex_) = false;
};

void BackgroundCleaner::ScheduleSlow(absl::Time deadline) {
  Impl::global().Schedule(&entry_, deadline);
}

void BackgroundCleaner::CancelSlow() { Impl::global().Cancel(&entry_); }

}  // namespace riegeli
