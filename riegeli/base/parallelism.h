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

#ifndef RIEGELI_BASE_PARALLELISM_H_
#define RIEGELI_BASE_PARALLELISM_H_

#include "absl/functional/any_invocable.h"
#include "absl/time/time.h"

namespace riegeli::parallelism_internal {

// Schedules `task` to be executed asynchronously.
void Schedule(absl::AnyInvocable<void() &&> task);

// Schedules `task` to be executed asynchronously at `deadline`.
//
// `task` runs on a timer thread and must be lightweight and non-blocking;
// heavier or blocking work should be dispatched to `Schedule()`.
void ScheduleAt(absl::Time deadline, absl::AnyInvocable<void() &&> task);

}  // namespace riegeli::parallelism_internal

#endif  // RIEGELI_BASE_PARALLELISM_H_
