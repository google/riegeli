// Copyright 2021 Google LLC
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

#include "riegeli/base/string_utils.h"

#include <stddef.h>

#include <string>

#include "absl/base/nullability.h"
#include "riegeli/base/arithmetic.h"
#include "riegeli/base/estimated_allocated_size.h"

ABSL_POINTERS_DEFAULT_NONNULL

namespace riegeli::string_utils_internal {

void ReserveAmortized(std::string& dest, size_t new_capacity) {
  const size_t old_capacity = dest.capacity();
  const size_t max_size = dest.max_size();
  size_t requested_capacity =
      old_capacity == std::string().capacity()
          ? new_capacity
          : UnsignedClamp(old_capacity + old_capacity / 2, new_capacity,
                          max_size);
  if (requested_capacity < max_size) {
    requested_capacity = UnsignedMin(
        EstimatedAllocatedSize(requested_capacity + 1) - 1, max_size);
  }
  dest.reserve(requested_capacity);
}

}  // namespace riegeli::string_utils_internal
