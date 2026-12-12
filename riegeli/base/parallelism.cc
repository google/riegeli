// Copyright 2017 Google LLC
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

#include "riegeli/base/parallelism.h"

#include <stddef.h>

#include <algorithm>
#include <thread>
#include <utility>
#include <vector>

#include "absl/base/no_destructor.h"
#include "absl/base/thread_annotations.h"
#include "absl/container/chunked_queue.h"
#include "absl/functional/any_invocable.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"

namespace riegeli::parallelism_internal {

namespace {

// A thread pool with lazily created worker threads, without a thread count
// limit. Worker threads exit after being idle for one minute.
class ThreadPool {
 public:
  ThreadPool() = default;

  ThreadPool(const ThreadPool&) = delete;
  ThreadPool& operator=(const ThreadPool&) = delete;

  void Schedule(absl::AnyInvocable<void() &&> task);

 private:
  absl::Mutex mutex_;
  size_t num_idle_threads_ ABSL_GUARDED_BY(mutex_) = 0;
  absl::chunked_queue<absl::AnyInvocable<void() &&>> tasks_
      ABSL_GUARDED_BY(mutex_);
};

inline void ThreadPool::Schedule(absl::AnyInvocable<void() &&> task) {
  {
    absl::MutexLock lock(mutex_);
    tasks_.push_back(std::move(task));
    if (num_idle_threads_ >= tasks_.size()) return;
  }
  std::thread([this] {
    for (;;) {
      absl::ReleasableMutexLock lock(mutex_);
      ++num_idle_threads_;
      mutex_.AwaitWithTimeout(
          absl::Condition(
              +[](ThreadPool* self) ABSL_EXCLUSIVE_LOCKS_REQUIRED(
                   self->mutex_) { return !self->tasks_.empty(); },
              this),
          absl::Minutes(1));
      --num_idle_threads_;
      if (tasks_.empty()) return;
      absl::AnyInvocable<void() &&> task = std::move(tasks_.front());
      tasks_.pop_front();
      lock.Release();
      std::move(task)();
    }
  }).detach();
}

// A timer queue backed by a lazily scheduled `Schedule()` task that runs
// scheduled tasks inline when their deadlines arrive.
class TimerQueue {
 public:
  TimerQueue() = default;

  TimerQueue(const TimerQueue&) = delete;
  TimerQueue& operator=(const TimerQueue&) = delete;

  void ScheduleAt(absl::Time deadline, absl::AnyInvocable<void() &&> task);

 private:
  struct Entry {
    absl::Time deadline;
    absl::AnyInvocable<void() &&> task;
  };

  // Min-heap comparator (earliest deadline at `front()`).
  struct Compare {
    bool operator()(const Entry& a, const Entry& b) const {
      return a.deadline > b.deadline;
    }
  };

  void Run();

  absl::Mutex mutex_;
  std::vector<Entry> entries_ ABSL_GUARDED_BY(mutex_);
  bool deadline_reduced_ ABSL_GUARDED_BY(mutex_) = false;
  bool task_running_ ABSL_GUARDED_BY(mutex_) = false;
};

inline void TimerQueue::ScheduleAt(absl::Time deadline,
                                   absl::AnyInvocable<void() &&> task) {
  {
    absl::MutexLock lock(mutex_);
    const bool earlier =
        entries_.empty() || deadline < entries_.front().deadline;
    entries_.push_back(Entry{deadline, std::move(task)});
    std::push_heap(entries_.begin(), entries_.end(), Compare());
    if (earlier) deadline_reduced_ = true;
    if (task_running_) return;
    task_running_ = true;
  }
  Schedule([this] { Run(); });
}

inline void TimerQueue::Run() {
  for (;;) {
    absl::AnyInvocable<void() &&> task;
    {
      absl::MutexLock lock(mutex_);
      for (;;) {
        if (entries_.empty()) {
          task_running_ = false;
          return;
        }
        if (entries_.front().deadline <= absl::Now()) break;
        deadline_reduced_ = false;
        mutex_.AwaitWithDeadline(absl::Condition(&deadline_reduced_),
                                 entries_.front().deadline);
      }
      std::pop_heap(entries_.begin(), entries_.end(), Compare());
      task = std::move(entries_.back().task);
      entries_.pop_back();
    }
    std::move(task)();
  }
}

}  // namespace

void Schedule(absl::AnyInvocable<void() &&> task) {
  static absl::NoDestructor<ThreadPool> thread_pool;
  thread_pool->Schedule(std::move(task));
}

void ScheduleAt(absl::Time deadline, absl::AnyInvocable<void() &&> task) {
  static absl::NoDestructor<TimerQueue> timer_queue;
  timer_queue->ScheduleAt(deadline, std::move(task));
}

}  // namespace riegeli::parallelism_internal
