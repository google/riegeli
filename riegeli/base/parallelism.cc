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

#include <thread>
#include <utility>

#include "absl/base/no_destructor.h"
#include "absl/base/thread_annotations.h"
#include "absl/container/chunked_queue.h"
#include "absl/functional/any_invocable.h"
#include "absl/synchronization/mutex.h"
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

}  // namespace

void Schedule(absl::AnyInvocable<void() &&> task) {
  static absl::NoDestructor<ThreadPool> thread_pool;
  thread_pool->Schedule(std::move(task));
}

}  // namespace riegeli::parallelism_internal
