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

#ifndef RIEGELI_BASE_BUFFERING_H_
#define RIEGELI_BASE_BUFFERING_H_

#include <stddef.h>

#include "absl/base/nullability.h"
#include "absl/base/optimization.h"

ABSL_POINTERS_DEFAULT_NONNULL

namespace riegeli {

// Typical bounds of sizes of memory blocks holding pieces of data in objects.
inline constexpr size_t kDefaultMinBlockSize = 512;
inline constexpr size_t kDefaultMaxBlockSize = size_t{64} << 10;

// When deciding whether to copy an array of bytes or share memory, prefer
// copying up to this length.
//
// Copying can often be done in an inlined fast path. Sharing has more overhead,
// especially in a virtual slow path, so copying sufficiently short lengths
// performs better.
inline constexpr size_t kMaxBytesToCopy = 511;

// Heuristics for whether a data structure with `allocated` bytes utilizing
// `used` bytes for actual data is considered wasteful: `allocated` is larger
// than `2 * used + kDefaultMinBlockSize` (512).
inline bool Wasteful(size_t allocated, size_t used) {
  if (ABSL_PREDICT_FALSE(used > allocated)) return false;
  const size_t unused = allocated - used;
  if (ABSL_PREDICT_TRUE(unused <= kDefaultMinBlockSize)) return false;
  return unused - riegeli::kDefaultMinBlockSize > used;
}

}  // namespace riegeli

#endif  // RIEGELI_BASE_BUFFERING_H_
