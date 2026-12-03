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

#include "riegeli/containers/linear_sorted_string_set.h"

#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <cstring>
#include <initializer_list>
#include <ios>
#include <optional>
#include <ostream>
#include <string>
#include <type_traits>
#include <utility>

#include "absl/base/attributes.h"
#include "absl/base/optimization.h"
#include "absl/log/absl_check.h"
#include "absl/numeric/bits.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/escaping.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "riegeli/base/arithmetic.h"
#include "riegeli/base/compact_string.h"
#include "riegeli/base/compare.h"
#include "riegeli/base/stream_utils.h"
#include "riegeli/bytes/compact_string_writer.h"
#include "riegeli/bytes/reader.h"
#include "riegeli/bytes/writer.h"
#include "riegeli/endian/endian_reading.h"
#include "riegeli/varint/varint_reading.h"
#include "riegeli/varint/varint_writing.h"

namespace riegeli {

namespace {

inline size_t CommonPrefix(absl::string_view a, absl::string_view b) {
  const size_t min_length = UnsignedMin(a.size(), b.size());
  size_t length = 0;
  if (min_length < sizeof(uint64_t)) {
    // Compare byte by byte.
    while (length < min_length) {
      if (a[length] != b[length]) return length;
      ++length;
    }
    return length;
  }

  // Compare whole blocks, except for the last pair.
  const size_t limit = min_length - sizeof(uint64_t);
  while (length < limit) {
    const uint64_t xor_result = ReadLittleEndian<uint64_t>(a.data() + length) ^
                                ReadLittleEndian<uint64_t>(b.data() + length);
    if (xor_result != 0) {
      return length + IntCast<size_t>(absl::countr_zero(xor_result)) / 8;
    }
    length += sizeof(uint64_t);
  }
  // Compare the last, possible incomplete blocks as whole blocks shifted
  // backwards.
  const uint64_t xor_result = ReadLittleEndian<uint64_t>(a.data() + limit) ^
                              ReadLittleEndian<uint64_t>(b.data() + limit);
  if (xor_result != 0) {
    return limit + IntCast<size_t>(absl::countr_zero(xor_result)) / 8;
  }
  return limit + sizeof(uint64_t);
}

struct DecodedElement {
  size_t shared_length;
  absl::string_view unshared;
};

// Decodes the next element from `[ptr, limit)` and advances `ptr` past it.
//
// Precondition: `ptr < limit`.
//
// `current_length` must hold the previous element's total length (`0` before
// the first element) for debug validation, and is updated to the decoded
// element's total length.
inline DecodedElement ReadNextElement(const char*& ptr, const char* limit,
                                      size_t& current_length) {
  uint64_t tagged_length;
  const size_t tagged_length_length =
      ReadVarint64(ptr, PtrDistance(ptr, limit), tagged_length);
  ABSL_ASSUME(tagged_length_length > 0);
  ptr += tagged_length_length;
  const uint64_t unshared_length = tagged_length >> 1;
  uint64_t shared_length = 0;
  if ((tagged_length & 1) != 0) {
    // `shared_length > 0` and is stored.
    const size_t shared_length_length =
        ReadVarint64(ptr, PtrDistance(ptr, limit), shared_length);
    ABSL_ASSUME(shared_length_length > 0);
    ptr += shared_length_length;
    // Compare `<` instead of `<=`, before `++shared_length`.
    ABSL_DCHECK_LT(shared_length, current_length)
        << "Malformed LinearSortedStringSet encoding "
           "(shared_length larger than previous element)";
    ++shared_length;
  }
  ABSL_DCHECK_LE(unshared_length, PtrDistance(ptr, limit))
      << "Malformed LinearSortedStringSet encoding (unshared)";
  current_length = IntCast<size_t>(shared_length + unshared_length);
  const absl::string_view unshared(ptr, IntCast<size_t>(unshared_length));
  ptr += unshared.size();
  return DecodedElement{IntCast<size_t>(shared_length), unshared};
}

}  // namespace

LinearSortedStringSet LinearSortedStringSet::FromSorted(
    std::initializer_list<absl::string_view> src) {
  return FromSorted<>(src);
}

LinearSortedStringSet LinearSortedStringSet::FromUnsorted(
    std::initializer_list<absl::string_view> src) {
  return FromUnsorted<>(src);
}

inline LinearSortedStringSet::LinearSortedStringSet(CompactString&& encoded)
    : encoded_(std::move(encoded)) {}

size_t LinearSortedStringSet::size() const {
  size_t size = 0;
  size_t current_length = 0;
  const absl::string_view encoded_view = encoded_;
  const char* ptr = encoded_view.data();
  const char* const limit = ptr + encoded_view.size();
  while (ptr != limit) {
    ReadNextElement(ptr, limit, current_length);
    ++size;
  }
  return size;
}

absl::string_view LinearSortedStringSet::first() const
    ABSL_ATTRIBUTE_LIFETIME_BOUND {
  ABSL_DCHECK(!empty())
      << "Failed precondition of LinearSortedStringSet::first(): empty set";
  const absl::string_view encoded_view = encoded_;
  uint64_t tagged_length;
  const size_t tagged_length_length =
      ReadVarint64(encoded_view.data(), encoded_view.size(), tagged_length);
  ABSL_ASSUME(tagged_length_length > 0);
  ABSL_DCHECK_EQ(tagged_length & 1, 0u)
      << "Malformed LinearSortedStringSet encoding "
         "(first element has shared_length > 0)";
  const uint64_t length = tagged_length >> 1;
  ABSL_DCHECK_LE(length, encoded_view.size() - tagged_length_length)
      << "Malformed LinearSortedStringSet encoding (unshared)";
  return absl::string_view(encoded_view.data() + tagged_length_length,
                           IntCast<size_t>(length));
}

std::string LinearSortedStringSet::last() const {
  ABSL_DCHECK(!empty())
      << "Failed precondition of LinearSortedStringSet::last(): empty set";
  SplitElementIterator iterator = split_elements().begin();
  SplitElement last;
  do {
    last = *iterator;
    ++iterator;
  } while (iterator != SplitElementIterator());
  return std::string(last);
}

bool LinearSortedStringSet::ContainsImpl(absl::string_view element,
                                         bool skip_first, size_t* index) const {
  const absl::string_view encoded_view = encoded_;
  const char* ptr = encoded_view.data();
  const char* const limit = ptr + encoded_view.size();
  if (ptr == limit) {
    if (index != nullptr) *index = 0;
    return false;
  }
  size_t current_index = 0;
  // Length of the most recently decoded element, used only for assertions in
  // `ReadNextElement()`.
  size_t current_length = 0;
  DecodedElement current = ReadNextElement(ptr, limit, current_length);
  ABSL_DCHECK_EQ(current.shared_length, 0u)
      << "Malformed LinearSortedStringSet encoding "
         "(first element has shared_length > 0)";
  // Length of the longest common prefix of `element` and the previous element
  // (or of `element` and the current element's shared prefix on the first
  // iteration when `skip_first` is `true`, or 0 before any comparison).
  size_t common_length = 0;
  const size_t element_size = element.size();

  if (skip_first) {
    // Skip comparing `element` against the first element (intended when
    // `element > first()`). If the second element shares a prefix with the
    // first, compute `common_length` against that prefix to establish the loop
    // invariants: if `current.shared_length > common_length`, then because
    // `element > first()`, the byte at `common_length` is less than
    // `element[common_length]`, so the loop below skips the second element.
    const absl::string_view first_element = current.unshared;
    current_index = 1;
    if (ptr == limit) {
      if (index != nullptr) *index = 1;
      return false;
    }
    current = ReadNextElement(ptr, limit, current_length);
    if (current.shared_length > 0) {
      ABSL_DCHECK_LE(current.shared_length, first_element.size())
          << "shared_length should not exceed first element size";
      common_length =
          CommonPrefix(first_element.substr(0, current.shared_length), element);
    }
  }

  // Loop invariants:
  //  * `current` is the decoded element at `current_index`, and
  //    `current_length` is its total length.
  //  * Every earlier element is less than `element`.
  //  * `common_length <= element.size()`, and `common_length` holds the longest
  //    common prefix length described at its declaration.
  //  * If `current.shared_length <= common_length`, the current element's
  //    shared prefix equals `element.substr(0, current.shared_length)`.
  //  * If `current.shared_length > common_length`, the current element's shared
  //    prefix matches `element` on `[0, common_length)` and its byte at
  //    `common_length` is less than `element[common_length]` (so the current
  //    element is less than `element` and `common_length` is their longest
  //    common prefix).
  for (;;) {
    if (current.shared_length > common_length) {
      // Skip the current element without reading its bytes (by the invariant
      // above, it is less than `element` and `common_length` remains their
      // longest common prefix).
    } else {
      // Compare only `current.unshared` against
      // `element.substr(current.shared_length)`. It would be incorrect to
      // assume that if `current.shared_length < common_length` then the current
      // element is greater than `element`, because `shared_length` is not
      // guaranteed to be maximal.
      ABSL_ASSUME(common_length <= element_size);
      const size_t common_in_unshared =
          CommonPrefix(current.unshared, element.substr(current.shared_length));
      common_length = current.shared_length + common_in_unshared;
      const size_t unshared_size = current.unshared.size();
      ABSL_ASSUME(common_in_unshared <= unshared_size);
      ABSL_ASSUME(common_length <= element_size);
      if (common_length == element_size) {
        // `element` is a prefix of the current element: found when the current
        // element ends here, otherwise it is greater than `element`.
        if (index != nullptr) *index = current_index;
        return common_in_unshared == unshared_size;
      }
      if (common_in_unshared < unshared_size &&
          (static_cast<unsigned char>(current.unshared[common_in_unshared]) >
           static_cast<unsigned char>(element[common_length]))) {
        // The current element and `element` first differ at `common_length`,
        // with the current element greater than `element`.
        if (index != nullptr) *index = current_index;
        return false;
      }
      // Otherwise the current element is less than `element`, and
      // `common_length` is their longest common prefix (either it is a strict
      // prefix of `element`, or its byte at `common_length` is less than
      // `element[common_length]`).
    }
    ++current_index;
    if (ptr == limit) break;
    // Before decoding the next element, the current element is less than
    // `element` and `common_length` is their longest common prefix. For the
    // next element:
    //  * If `shared_length <= common_length`, its shared prefix is a prefix of
    //    `element.substr(0, common_length)`.
    //  * If `shared_length > common_length`, the current element had at least
    //    `common_length + 1` bytes (not a strict prefix of `element`), so its
    //    byte at `common_length` was less than `element[common_length]`, and
    //    the next element inherits that mismatching byte.
    current = ReadNextElement(ptr, limit, current_length);
  }

  if (index != nullptr) *index = current_index;
  return false;  // Not found.
}

bool LinearSortedStringSet::Equal(const LinearSortedStringSet& a,
                                  const LinearSortedStringSet& b) {
  return std::equal(a.split_elements().cbegin(), SplitElementIterator(),
                    b.split_elements().cbegin(), SplitElementIterator());
}

StrongOrdering LinearSortedStringSet::Compare(const LinearSortedStringSet& a,
                                              const LinearSortedStringSet& b) {
  SplitElementIterator a_iter = a.split_elements().cbegin();
  SplitElementIterator b_iter = b.split_elements().cbegin();
  while (a_iter != SplitElementIterator()) {
    if (b_iter == SplitElementIterator()) return StrongOrdering::greater;
    if (const StrongOrdering ordering = riegeli::Compare(*a_iter, *b_iter);
        ordering != 0) {
      return ordering;
    }
    ++a_iter;
    ++b_iter;
  }
  return b_iter == SplitElementIterator() ? StrongOrdering::equal
                                          : StrongOrdering::less;
}

absl::Status LinearSortedStringSet::EncodeImpl(Writer& dest) const {
  if (ABSL_PREDICT_FALSE(!WriteVarint64(uint64_t{encoded_.size()}, dest))) {
    return dest.status();
  }
  if (ABSL_PREDICT_FALSE(!dest.Write(encoded_))) return dest.status();
  return absl::OkStatus();
}

absl::Status LinearSortedStringSet::DecodeImpl(Reader& src,
                                               DecodeOptions options) {
  uint64_t encoded_size;
  if (ABSL_PREDICT_FALSE(!ReadVarint64(src, encoded_size))) {
    return src.StatusOrAnnotate(
        absl::InvalidArgumentError("Malformed LinearSortedStringSet encoding "
                                   "(encoded_size)"));
  }
  if (ABSL_PREDICT_FALSE(encoded_size > options.max_encoded_size())) {
    return src.AnnotateStatus(absl::ResourceExhaustedError(absl::StrCat(
        "Maximum LinearSortedStringSet encoded length exceeded: ", encoded_size,
        " > ", options.max_encoded_size())));
  }
  CompactString encoded(IntCast<size_t>(encoded_size));
  if (ABSL_PREDICT_FALSE(
          !src.Read(IntCast<size_t>(encoded_size), encoded.data()))) {
    return src.StatusOrAnnotate(
        absl::InvalidArgumentError("Malformed LinearSortedStringSet encoding "
                                   "(encoded)"));
  }

  // Validate `encoded` and update `*options.decode_state()`.
  size_t size = 0;
  size_t current_length = 0;
  CompactString current_if_validated_and_shared;
  std::optional<absl::string_view> current_if_validated;
  if (options.decode_state() != nullptr &&
      options.decode_state()->last != nullptr) {
    current_if_validated = *options.decode_state()->last;
  }
  const absl::string_view encoded_view = encoded;
  const char* ptr = encoded_view.data();
  const char* const limit = ptr + encoded_view.size();
  while (ptr != limit) {
    uint64_t tagged_length;
    const size_t tagged_length_length =
        ReadVarint64(ptr, PtrDistance(ptr, limit), tagged_length);
    if (ABSL_PREDICT_FALSE(tagged_length_length == 0)) {
      return src.AnnotateStatus(absl::InvalidArgumentError(
          "Malformed LinearSortedStringSet encoding (tagged_length)"));
    }
    ptr += tagged_length_length;
    const uint64_t unshared_length = tagged_length >> 1;
    if ((tagged_length & 1) == 0) {
      // `shared_length == 0` and is not stored.
      if (ABSL_PREDICT_FALSE(unshared_length > PtrDistance(ptr, limit))) {
        return src.AnnotateStatus(absl::InvalidArgumentError(
            "Malformed LinearSortedStringSet encoding (unshared)"));
      }
      current_length = IntCast<size_t>(unshared_length);
      if (options.validate()) {
        if (ABSL_PREDICT_TRUE(current_if_validated != std::nullopt) &&
            ABSL_PREDICT_FALSE(absl::string_view(ptr, current_length) <=
                               *current_if_validated)) {
          return src.AnnotateStatus(absl::InvalidArgumentError(absl::StrCat(
              "Elements are not sorted and unique: new \"",
              absl::CHexEscape(absl::string_view(ptr, current_length)),
              "\" <= last \"", absl::CHexEscape(*current_if_validated), "\"")));
        }
        current_if_validated_and_shared.clear();
        current_if_validated = absl::string_view(ptr, current_length);
      }
    } else {
      // `shared_length > 0` and is stored.
      uint64_t shared_length;
      const size_t shared_length_length =
          ReadVarint64(ptr, PtrDistance(ptr, limit), shared_length);
      if (ABSL_PREDICT_FALSE(shared_length_length == 0)) {
        return src.AnnotateStatus(absl::InvalidArgumentError(
            "Malformed LinearSortedStringSet encoding (shared_length)"));
      }
      ptr += shared_length_length;
      // Compare `>=` instead of `>`, before `++shared_length`.
      if (ABSL_PREDICT_FALSE(shared_length >= current_length)) {
        return src.AnnotateStatus(absl::InvalidArgumentError(
            "Malformed LinearSortedStringSet encoding "
            "(shared_length larger than previous element)"));
      }
      ++shared_length;
      if (ABSL_PREDICT_FALSE(unshared_length > PtrDistance(ptr, limit))) {
        return src.AnnotateStatus(absl::InvalidArgumentError(
            "Malformed LinearSortedStringSet encoding (unshared)"));
      }
      current_length = IntCast<size_t>(shared_length + unshared_length);
      if (options.validate()) {
        if (ABSL_PREDICT_TRUE(current_if_validated != std::nullopt) &&
            ABSL_PREDICT_FALSE(absl::string_view(ptr, unshared_length) <=
                               current_if_validated->substr(shared_length))) {
          return src.AnnotateStatus(absl::InvalidArgumentError(absl::StrCat(
              "Elements are not sorted and unique: new \"",
              absl::CHexEscape(
                  absl::StrCat(current_if_validated->substr(0, shared_length),
                               absl::string_view(ptr, unshared_length))),
              "\" <= last \"", absl::CHexEscape(*current_if_validated), "\"")));
        }
        // The unshared part of the next element will be written here.
        char* current_unshared;
        if (current_if_validated_and_shared.empty()) {
          ABSL_DCHECK(current_if_validated != std::nullopt)
              << "shared_length > 0 implies that this is not the first element";
          char* const current_data =
              current_if_validated_and_shared.resize(current_length, 0);
          std::memcpy(current_data, current_if_validated->data(),
                      IntCast<size_t>(shared_length));
          current_unshared = current_data + IntCast<size_t>(shared_length);
        } else {
          current_unshared = current_if_validated_and_shared.resize(
              current_length, IntCast<size_t>(shared_length));
        }
        std::memcpy(current_unshared, ptr, IntCast<size_t>(unshared_length));
        current_if_validated = current_if_validated_and_shared;
      }
    }
    ptr += IntCast<size_t>(unshared_length);
    ++size;
  }
  if (options.decode_state() != nullptr && size > 0) {
    options.decode_state()->cumulative_size += size;
    if (options.validate()) {
      if (current_if_validated_and_shared.empty()) {
        options.decode_state()->last = *current_if_validated;
      } else {
        options.decode_state()->last =
            std::move(current_if_validated_and_shared);
      }
    }
  }
  encoded_ = std::move(encoded);
  return absl::OkStatus();
}

LinearSortedStringSet::Iterator& LinearSortedStringSet::Iterator::operator++() {
  ABSL_DCHECK(cursor_ != nullptr)
      << "Failed precondition of "
         "LinearSortedStringSet::Iterator::operator++: "
         "iterator is end()";
  if (cursor_ == limit_) {
    // `end()` was reached.
    cursor_ = nullptr;  // Mark `end()`.
    length_if_unshared_ = 0;
    // `current_if_shared_` is kept for the last `reference` to remain valid.
    return *this;
  }
  const char* ptr = cursor_;
  uint64_t tagged_length;
  const size_t tagged_length_length =
      ReadVarint64(ptr, PtrDistance(ptr, limit_), tagged_length);
  ABSL_ASSUME(tagged_length_length > 0);
  ptr += tagged_length_length;
  const uint64_t unshared_length = tagged_length >> 1;
  if ((tagged_length & 1) == 0) {
    // `shared_length == 0` and is not stored.
    ABSL_DCHECK_LE(unshared_length, PtrDistance(ptr, limit_))
        << "Malformed LinearSortedStringSet encoding (unshared)";
    current_if_shared_.clear();
    length_if_unshared_ = IntCast<size_t>(unshared_length);
    ptr += IntCast<size_t>(unshared_length);
    cursor_ = ptr;
    return *this;
  }
  // `shared_length > 0` and is stored.
  uint64_t shared_length;
  const size_t shared_length_length =
      ReadVarint64(ptr, PtrDistance(ptr, limit_), shared_length);
  ABSL_ASSUME(shared_length_length > 0);
  ptr += shared_length_length;
  // Compare `<` instead of `<=`, before `++shared_length`.
  ABSL_DCHECK_LT(shared_length, length_if_unshared_ > 0
                                    ? length_if_unshared_
                                    : current_if_shared_.size())
      << "Malformed LinearSortedStringSet encoding "
         "(shared_length larger than previous element)";
  ++shared_length;
  ABSL_DCHECK_LE(unshared_length, PtrDistance(ptr, limit_))
      << "Malformed LinearSortedStringSet encoding (unshared)";
  const size_t new_size = IntCast<size_t>(shared_length + unshared_length);
  // The unshared part of the next element will be written here.
  char* current_unshared;
  if (length_if_unshared_ > 0) {
    char* const current_data = current_if_shared_.resize(new_size, 0);
    std::memcpy(current_data, cursor_ - length_if_unshared_,
                IntCast<size_t>(shared_length));
    current_unshared = current_data + IntCast<size_t>(shared_length);
  } else {
    current_unshared =
        current_if_shared_.resize(new_size, IntCast<size_t>(shared_length));
  }
  std::memcpy(current_unshared, ptr, IntCast<size_t>(unshared_length));
  length_if_unshared_ = 0;
  ptr += IntCast<size_t>(unshared_length);
  cursor_ = ptr;
  return *this;
}

LinearSortedStringSet::SplitElement::operator std::string() const {
  return absl::StrCat(prefix(), suffix());
}

void LinearSortedStringSet::SplitElement::Output(std::ostream& dest) const {
  WriteWithPadding(dest, size(), [&] {
    dest.write(prefix().data(), IntCast<std::streamsize>(prefix().size()));
    dest.write(suffix().data(), IntCast<std::streamsize>(suffix().size()));
  });
}

LinearSortedStringSet::SplitElementIterator&
LinearSortedStringSet::SplitElementIterator::operator++() {
  ABSL_DCHECK(cursor_ != nullptr)
      << "Failed precondition of "
         "LinearSortedStringSet::SplitElementIterator::operator++: "
         "iterator is end()";
  if (cursor_ == limit_) {
    // `end()` was reached.
    cursor_ = nullptr;  // Mark `end()`.
    prefix_ = absl::string_view();
    suffix_length_ = 0;
    // `prefix_if_stored_` is kept for the last `reference` to remain valid.
    return *this;
  }
  const char* ptr = cursor_;
  uint64_t tagged_length;
  const size_t tagged_length_length =
      ReadVarint64(ptr, PtrDistance(ptr, limit_), tagged_length);
  ABSL_ASSUME(tagged_length_length > 0);
  ptr += tagged_length_length;
  const uint64_t unshared_length = tagged_length >> 1;
  if ((tagged_length & 1) == 0) {
    // `shared_length == 0` and is not stored.
    ABSL_DCHECK_LE(unshared_length, PtrDistance(ptr, limit_))
        << "Malformed LinearSortedStringSet encoding (unshared)";
    prefix_ = absl::string_view();
    suffix_length_ = IntCast<size_t>(unshared_length);
    ptr += IntCast<size_t>(unshared_length);
    cursor_ = ptr;
    return *this;
  }
  // `shared_length > 0` and is stored.
  uint64_t shared_length;
  const size_t shared_length_length =
      ReadVarint64(ptr, PtrDistance(ptr, limit_), shared_length);
  ABSL_ASSUME(shared_length_length > 0);
  ptr += shared_length_length;
  // Compare `<` instead of `<=`, before `++shared_length`.
  ABSL_DCHECK_LT(shared_length, prefix_.size() + suffix_length_)
      << "Malformed LinearSortedStringSet encoding "
         "(shared_length larger than previous element)";
  ++shared_length;
  ABSL_DCHECK_LE(unshared_length, PtrDistance(ptr, limit_))
      << "Malformed LinearSortedStringSet encoding (unshared)";
  if (shared_length <= prefix_.size()) {
    prefix_ = prefix_.substr(0, IntCast<size_t>(shared_length));
  } else if (prefix_.empty()) {
    prefix_ = absl::string_view(cursor_ - suffix_length_,
                                IntCast<size_t>(shared_length));
  } else {
    // Append
    // `absl::string_view(cursor_ - suffix_length_,
    //                    IntCast<size_t>(shared_length) - prefix_.size())`
    // to `prefix_`, using `prefix_if_stored_` for storage.

    // The new prefix.
    char* prefix_data;
    // The suffix of the new prefix which is not shared with the previous
    // element will be written here.
    char* prefix_unshared;
    if (prefix_if_stored_.data() == prefix_.data()) {
      ABSL_DCHECK_GE(prefix_if_stored_.size(), prefix_.size())
          << "Failed invariant of LinearSortedStringSet::SplitElementIterator: "
             "prefix_ overflows prefix_if_stored_";
      // `prefix_if_stored_` already begins with `prefix_`.
      prefix_unshared = prefix_if_stored_.resize(IntCast<size_t>(shared_length),
                                                 prefix_.size());
      prefix_data = prefix_unshared - prefix_.size();
    } else {
      // Copy `prefix_` to the beginning of `prefix_if_stored_` first.
      prefix_data = prefix_if_stored_.resize(IntCast<size_t>(shared_length), 0);
      std::memcpy(prefix_data, prefix_.data(), prefix_.size());
      prefix_unshared = prefix_data + prefix_.size();
    }
    std::memcpy(prefix_unshared, cursor_ - suffix_length_,
                IntCast<size_t>(shared_length) - prefix_.size());
    prefix_ = absl::string_view(prefix_data, IntCast<size_t>(shared_length));
  }
  ptr += IntCast<size_t>(unshared_length);
  cursor_ = ptr;
  suffix_length_ = IntCast<size_t>(unshared_length);
  return *this;
}

bool LinearSortedStringSet::SplitElement::Equal(const SplitElement& a,
                                                const SplitElement& b) {
  if (a.size() != b.size()) return false;
  const size_t a_prefix_size = a.prefix().size();
  const size_t a_suffix_size = a.suffix().size();
  const size_t b_prefix_size = b.prefix().size();
  const size_t b_suffix_size = b.suffix().size();
  if (a_prefix_size < b_prefix_size) {
    const size_t split_point_distance = b_prefix_size - a_prefix_size;
    // Implied by `a.size() == b.size()`.
    ABSL_ASSUME(split_point_distance <= a_suffix_size);
    ABSL_ASSUME(a_suffix_size - split_point_distance == b_suffix_size);
    return a.prefix() == b.prefix().substr(0, a_prefix_size) &&
           a.suffix().substr(0, split_point_distance) ==
               b.prefix().substr(a_prefix_size) &&
           a.suffix().substr(split_point_distance) == b.suffix();
  } else if (a_prefix_size == b_prefix_size) {
    // Implied by `a.size() == b.size()` and `a_prefix_size == b_prefix_size`.
    ABSL_ASSUME(a_suffix_size == b_suffix_size);
    return a.prefix() == b.prefix() && a.suffix() == b.suffix();
  } else {
    const size_t split_point_distance = a_prefix_size - b_prefix_size;
    // Implied by `a.size() == b.size()`.
    ABSL_ASSUME(split_point_distance <= b_suffix_size);
    ABSL_ASSUME(b_suffix_size - split_point_distance == a_suffix_size);
    return a.prefix().substr(0, b_prefix_size) == b.prefix() &&
           a.prefix().substr(b_prefix_size) ==
               b.suffix().substr(0, split_point_distance) &&
           a.suffix() == b.suffix().substr(split_point_distance);
  }
}

StrongOrdering LinearSortedStringSet::SplitElement::Compare(
    const SplitElement& a, const SplitElement& b) {
  if (a.prefix().size() < b.prefix().size()) {
    if (const StrongOrdering ordering = riegeli::Compare(
            a.prefix(), b.prefix().substr(0, a.prefix().size()));
        ordering != 0) {
      return ordering;
    }
    return riegeli::Compare(
        a.suffix(),
        SplitElement(b.prefix().substr(a.prefix().size()), b.suffix()));
  } else if (a.prefix().size() == b.prefix().size()) {
    if (const StrongOrdering ordering =
            riegeli::Compare(a.prefix(), b.prefix());
        ordering != 0) {
      return ordering;
    }
    return riegeli::Compare(a.suffix(), b.suffix());
  } else {
    if (const StrongOrdering ordering = riegeli::Compare(
            a.prefix().substr(0, b.prefix().size()), b.prefix());
        ordering != 0) {
      return ordering;
    }
    return riegeli::Compare(
        SplitElement(a.prefix().substr(b.prefix().size()), a.suffix()),
        b.suffix());
  }
}

bool LinearSortedStringSet::SplitElement::Equal(const SplitElement& a,
                                                absl::string_view b) {
  if (a.size() != b.size()) return false;
  const size_t a_prefix_size = a.prefix().size();
  const size_t a_suffix_size = a.suffix().size();
  const size_t b_size = b.size();
  // Implied by `a.size() == b.size()`.
  ABSL_ASSUME(a_prefix_size <= b_size);
  ABSL_ASSUME(a_suffix_size == b_size - a_prefix_size);
  return a.prefix() == b.substr(0, a_prefix_size) &&
         a.suffix() == b.substr(a_prefix_size);
}

StrongOrdering LinearSortedStringSet::SplitElement::Compare(
    const SplitElement& a, absl::string_view b) {
  if (a.prefix().size() <= b.size()) {
    if (const StrongOrdering ordering =
            riegeli::Compare(a.prefix(), b.substr(0, a.prefix().size()));
        ordering != 0) {
      return ordering;
    }
    return riegeli::Compare(a.suffix(), b.substr(a.prefix().size()));
  } else {
    if (const StrongOrdering ordering =
            riegeli::Compare(a.prefix().substr(0, b.size()), b);
        ordering != 0) {
      return ordering;
    }
    return StrongOrdering::greater;
  }
}

LinearSortedStringSet::Builder::Builder() = default;

LinearSortedStringSet::Builder::Builder(Builder&& that) noexcept
    : writer_(
          std::exchange(that.writer_, CompactStringWriter<CompactString>())),
      size_(std::exchange(that.size_, 0)),
      last_(std::exchange(that.last_, std::string())) {}

LinearSortedStringSet::Builder& LinearSortedStringSet::Builder::operator=(
    Builder&& that) noexcept {
  writer_ = std::exchange(that.writer_, CompactStringWriter<CompactString>());
  size_ = std::exchange(that.size_, 0);
  last_ = std::exchange(that.last_, std::string());
  return *this;
}

LinearSortedStringSet::Builder::~Builder() = default;

void LinearSortedStringSet::Builder::Reset() {
  writer_.Reset();
  size_ = 0;
  last_.clear();
}

bool LinearSortedStringSet::Builder::InsertNext(absl::string_view element) {
  const absl::StatusOr<bool> inserted = TryInsertNext(element);
  ABSL_CHECK_OK(inserted)
      << "Failed precondition of LinearSortedStringSet::Builder::InsertNext()";
  return *inserted;
}

template <typename Element,
          std::enable_if_t<std::is_same_v<Element, std::string>, int>>
bool LinearSortedStringSet::Builder::InsertNext(Element&& element) {
  // `std::move(element)` is correct and `std::forward<Element>(element)` is not
  // necessary: `Element` is always `std::string`, never an lvalue reference.
  const absl::StatusOr<bool> inserted = TryInsertNext(std::move(element));
  ABSL_CHECK_OK(inserted)
      << "Failed precondition of LinearSortedStringSet::Builder::InsertNext()";
  return *inserted;
}

template bool LinearSortedStringSet::Builder::InsertNext(std::string&& element);

absl::StatusOr<bool> LinearSortedStringSet::Builder::TryInsertNext(
    absl::string_view element) {
  return InsertNextImpl(
      element, [this](absl::string_view element, size_t shared_length) {
        last_.erase(shared_length);
        const absl::string_view unshared(element.data() + shared_length,
                                         element.size() - shared_length);
        last_.append(unshared);
        ABSL_DCHECK_EQ(last_, element) << "last_ incorrectly reconstructed";
        return unshared;
      });
}

template <typename Element,
          std::enable_if_t<std::is_same_v<Element, std::string>, int>>
absl::StatusOr<bool> LinearSortedStringSet::Builder::TryInsertNext(
    Element&& element) {
  // `std::move(element)` is correct and `std::forward<Element>(element)` is not
  // necessary: `Element` is always `std::string`, never an lvalue reference.
  return InsertNextImpl(std::move(element),
                        [this](std::string&& element, size_t shared_length) {
                          last_ = std::move(element);
                          return absl::string_view(last_).substr(shared_length);
                        });
}

template absl::StatusOr<bool> LinearSortedStringSet::Builder::TryInsertNext(
    std::string&& element);

template <typename Element, typename UpdateLast>
absl::StatusOr<bool> LinearSortedStringSet::Builder::InsertNextImpl(
    Element&& element, UpdateLast update_last) {
  ABSL_DCHECK(writer_.is_open())
      << "Failed precondition of "
         "LinearSortedStringSet::Builder::TryInsertNext(): "
         "set already built or moved from";
  size_t shared_length = CommonPrefix(last_, element);
  const absl::string_view unshared_element(element.data() + shared_length,
                                           element.size() - shared_length);
  const absl::string_view unshared_last(last_.data() + shared_length,
                                        last_.size() - shared_length);
  if (ABSL_PREDICT_FALSE(unshared_element <= unshared_last) && !empty()) {
    if (ABSL_PREDICT_TRUE(unshared_element == unshared_last)) return false;
    return absl::FailedPreconditionError(absl::StrCat(
        "Elements are not sorted: new \"", absl::CHexEscape(element),
        "\" < last \"", absl::CHexEscape(last()), "\""));
  }
  if (shared_length == 1) {
    // If only the first byte is shared, write the element fully unshared.
    // The encoded length is the same, and this allows `Iterator` to avoid
    // allocating the string.
    shared_length = 0;
  }
  const absl::string_view unshared =
      update_last(std::forward<Element>(element), shared_length);
  const size_t unshared_length = unshared.size();
  // `shared_length` is stored if `shared_length > 0`.
  const uint64_t tagged_length =
      (uint64_t{unshared_length} << 1) |
      (shared_length > 0 ? uint64_t{1} : uint64_t{0});
  WriteVarint64(tagged_length, writer_);
  if (shared_length > 0) WriteVarint64(uint64_t{shared_length - 1}, writer_);
  writer_.Write(unshared);
  ++size_;
  return true;
}

LinearSortedStringSet LinearSortedStringSet::Builder::Build() {
  ABSL_DCHECK(writer_.is_open())
      << "Failed precondition of LinearSortedStringSet::Builder::Build(): "
         "set already built or moved from";
  const bool close_ok = writer_.Close();
  ABSL_DCHECK(close_ok) << "CompactStringWriter has no reason to fail: "
                        << writer_.status();
  writer_.dest().shrink_to_fit();
  LinearSortedStringSet set(std::move(writer_.dest()));
  writer_.Reset();
  size_ = 0;
  last_.clear();
  ABSL_DCHECK(empty())
      << "Failed postcondition of LinearSortedStringSet::Builder::Build(): "
         "builder should be empty";
  return set;
}

}  // namespace riegeli
