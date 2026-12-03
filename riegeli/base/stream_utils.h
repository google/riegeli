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

#ifndef RIEGELI_BASE_STREAM_UTILS_H_
#define RIEGELI_BASE_STREAM_UTILS_H_

#include <stddef.h>

#include <ostream>
#include <string>
#include <utility>

#include "absl/base/attributes.h"
#include "absl/base/nullability.h"
#include "absl/strings/string_view.h"
#include "riegeli/base/types.h"

ABSL_POINTERS_DEFAULT_NONNULL

namespace riegeli {

// Writes `length` copies of `fill` to `dest`.
void WritePadding(std::ostream& dest, size_t length, char fill);

// Writes a value to `dest`, including padding configured in `dest`.
// Resets `dest.width()` to 0 afterwards.
//
// `length` is the number of characters in the value. `callback()` is called
// to write the value; it should use unformatted output, i.e. `dest.write()`.
template <typename Callback>
void WriteWithPadding(std::ostream& dest, Position length,
                      Callback&& callback) {
  std::ostream::sentry sentry(dest);
  if (sentry) {
    size_t left_pad = 0;
    size_t right_pad = 0;
    if (dest.width() > 0) {
      if (static_cast<size_t>(dest.width()) > length) {
        const size_t pad =
            static_cast<size_t>(dest.width()) - static_cast<size_t>(length);
        if ((dest.flags() & dest.adjustfield) == dest.left) {
          right_pad = pad;
        } else {
          left_pad = pad;
        }
      }
      dest.width(0);
    }
    if (left_pad > 0) WritePadding(dest, left_pad, dest.fill());
    std::forward<Callback>(callback)();
    if (right_pad > 0) WritePadding(dest, right_pad, dest.fill());
  }
}

// A sink for `AbslStringify()` which appends to a `std::string`.
class StringStringifySink {
 public:
  explicit StringStringifySink(std::string* dest ABSL_ATTRIBUTE_LIFETIME_BOUND)
      : dest_(dest) {}

  StringStringifySink(const StringStringifySink& that) = default;
  StringStringifySink& operator=(const StringStringifySink& that) = default;

  std::string* dest() const { return dest_; }

  void Append(size_t length, char fill) { dest_->append(length, fill); }
  void Append(absl::string_view src) { dest_->append(src); }
  friend void AbslFormatFlush(StringStringifySink* dest,
                              absl::string_view src) {
    dest->Append(src);
  }

 private:
  std::string* dest_;
};

}  // namespace riegeli

#endif  // RIEGELI_BASE_STREAM_UTILS_H_
