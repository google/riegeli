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

#include "riegeli/containers/chunked_sorted_string_set.h"

#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <initializer_list>
#include <memory>
#include <new>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/base/optimization.h"
#include "absl/log/absl_check.h"
#include "absl/numeric/bits.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/escaping.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "riegeli/base/arithmetic.h"
#include "riegeli/base/binary_search.h"
#include "riegeli/base/compare.h"
#include "riegeli/bytes/reader.h"
#include "riegeli/bytes/writer.h"
#include "riegeli/containers/linear_sorted_string_set.h"
#include "riegeli/varint/varint_reading.h"
#include "riegeli/varint/varint_writing.h"

namespace riegeli {

ChunkedSortedStringSet ChunkedSortedStringSet::FromSorted(
    std::initializer_list<absl::string_view> src, Options options) {
  return FromSorted<>(src, options);
}

ChunkedSortedStringSet ChunkedSortedStringSet::FromUnsorted(
    std::initializer_list<absl::string_view> src, Options options) {
  return FromUnsorted<>(src, options);
}

inline ChunkedSortedStringSet::ChunkedSortedStringSet(
    LinearSortedStringSet* chunks, size_t num_chunks, int chunk_size_log2)
    : chunks_(chunks),
      num_chunks_and_log2_(PackNumChunksAndLog2(num_chunks, chunk_size_log2)) {}

ChunkedSortedStringSet::ChunkedSortedStringSet(
    const LinearSortedStringSet& src) {
  if (src.empty()) return;
  LinearSortedStringSet* const chunks =
      std::allocator<LinearSortedStringSet>().allocate(1);
  new (chunks) LinearSortedStringSet(src);
  chunks_ = chunks;
  num_chunks_and_log2_ = PackNumChunksAndLog2(1, kMaxChunkSizeLog2);
}

ChunkedSortedStringSet::ChunkedSortedStringSet(LinearSortedStringSet&& src) {
  if (src.empty()) return;
  LinearSortedStringSet* const chunks =
      std::allocator<LinearSortedStringSet>().allocate(1);
  new (chunks) LinearSortedStringSet(std::move(src));
  chunks_ = chunks;
  num_chunks_and_log2_ = PackNumChunksAndLog2(1, kMaxChunkSizeLog2);
}

ChunkedSortedStringSet::ChunkedSortedStringSet(
    const ChunkedSortedStringSet& that)
    : chunks_(CopyChunks(that.chunks_, that.num_chunks())),
      num_chunks_and_log2_(that.num_chunks_and_log2_) {}

ChunkedSortedStringSet& ChunkedSortedStringSet::operator=(
    const ChunkedSortedStringSet& that) {
  LinearSortedStringSet* const new_chunks =
      CopyChunks(that.chunks_, that.num_chunks());
  DestroyChunks(
      std::exchange(chunks_, new_chunks),
      std::exchange(num_chunks_and_log2_, that.num_chunks_and_log2_) >>
          kLog2Bits);
  return *this;
}

inline LinearSortedStringSet* ChunkedSortedStringSet::CopyChunks(
    const LinearSortedStringSet* src, size_t num_chunks) {
  if (src == nullptr) return nullptr;
  LinearSortedStringSet* const dest =
      std::allocator<LinearSortedStringSet>().allocate(num_chunks);
  std::uninitialized_copy_n(src, num_chunks, dest);
  return dest;
}

void ChunkedSortedStringSet::DestroyChunksSlow(LinearSortedStringSet* chunks,
                                               size_t num_chunks) {
  std::destroy_n(chunks, num_chunks);
  std::allocator<LinearSortedStringSet>().deallocate(chunks, num_chunks);
}

LinearSortedStringSet ChunkedSortedStringSet::TheChunk() const& {
  ABSL_DCHECK(has_single_chunk())
      << "Failed precondition of ChunkedSortedStringSet::TheChunk(): "
         "set has more than one chunk";
  if (chunks_ == nullptr) return LinearSortedStringSet();
  return chunks_[0];
}

LinearSortedStringSet ChunkedSortedStringSet::TheChunk() && {
  ABSL_DCHECK(has_single_chunk())
      << "Failed precondition of ChunkedSortedStringSet::TheChunk(): "
         "set has more than one chunk";
  if (chunks_ == nullptr) return LinearSortedStringSet();
  LinearSortedStringSet chunk = std::move(chunks_[0]);
  DestroyChunks(std::exchange(chunks_, nullptr), 1);
  num_chunks_and_log2_ = 0;
  return chunk;
}

bool ChunkedSortedStringSet::ContainsImpl(absl::string_view element) const {
  if (chunks_ == nullptr) return false;
  SearchResult<const LinearSortedStringSet*> chunk =
      BinarySearch<const LinearSortedStringSet*>(
          chunks_ + 1, chunks_ + num_chunks(), CompareFirst{element});
  if (chunk.ordering == 0) return true;
  --chunk.found;
  if (chunk.found == chunks_) {
    return chunk.found->contains(element);
  }
  return chunk.found->contains_skip_first(element);
}

bool ChunkedSortedStringSet::ContainsWithIndexImpl(absl::string_view element,
                                                   size_t& index) const {
  if (chunks_ == nullptr) {
    index = 0;
    return false;
  }
  SearchResult<const LinearSortedStringSet*> chunk =
      BinarySearch<const LinearSortedStringSet*>(
          chunks_ + 1, chunks_ + num_chunks(), CompareFirst{element});
  if (chunk.ordering == 0) {
    index = PtrDistance(chunks_, chunk.found) << chunk_size_log2();
    return true;
  }
  --chunk.found;
  if (chunk.found == chunks_) {
    return chunk.found->contains(element, &index);
  }
  const bool result = chunk.found->contains_skip_first(element, &index);
  index += PtrDistance(chunks_, chunk.found) << chunk_size_log2();
  return result;
}

bool ChunkedSortedStringSet::Equal(const ChunkedSortedStringSet& a,
                                   const ChunkedSortedStringSet& b) {
  if (a.chunks_ == b.chunks_) return true;
  if (a.chunks_ == nullptr || b.chunks_ == nullptr) return false;
  if (a.chunk_size_log2() == b.chunk_size_log2() &&
      a.num_chunks() != b.num_chunks()) {
    return false;
  }
  return std::equal(a.split_elements().cbegin(), SplitElementIterator(),
                    b.split_elements().cbegin(), SplitElementIterator());
}

StrongOrdering ChunkedSortedStringSet::Compare(
    const ChunkedSortedStringSet& a, const ChunkedSortedStringSet& b) {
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

size_t ChunkedSortedStringSet::EncodedSize() const {
  const size_t n = num_chunks();
  size_t encoded_size = LengthVarint64(uint64_t{n});
  for (size_t i = 0; i < n; ++i) encoded_size += chunks_[i].EncodedSize();
  return encoded_size;
}

absl::Status ChunkedSortedStringSet::EncodeImpl(Writer& dest) const {
  const size_t n = num_chunks();
  if (ABSL_PREDICT_FALSE(!WriteVarint64(uint64_t{n}, dest))) {
    return dest.status();
  }
  for (size_t i = 0; i < n; ++i) {
    if (absl::Status status = chunks_[i].Encode(dest);
        ABSL_PREDICT_FALSE(!status.ok())) {
      return status;
    }
  }
  return absl::OkStatus();
}

absl::Status ChunkedSortedStringSet::DecodeImpl(Reader& src,
                                                DecodeOptions options) {
  uint64_t num_chunks;
  if (ABSL_PREDICT_FALSE(!ReadVarint64(src, num_chunks))) {
    return src.StatusOrAnnotate(
        absl::InvalidArgumentError("Malformed ChunkedSortedStringSet encoding "
                                   "(num_chunks)"));
  }
  const size_t max_num_chunks =
      UnsignedMin(options.max_num_chunks(), kMaxNumChunks);
  if (ABSL_PREDICT_FALSE(num_chunks > max_num_chunks)) {
    return src.AnnotateStatus(absl::ResourceExhaustedError(absl::StrCat(
        "Maximum ChunkedSortedStringSet number of chunks exceeded: ",
        num_chunks, " > ", max_num_chunks)));
  }
  if (num_chunks == 0) {
    *this = ChunkedSortedStringSet();
    return absl::OkStatus();
  }

  const size_t num_chunks_size = IntCast<size_t>(num_chunks);
  LinearSortedStringSet* const chunks =
      std::allocator<LinearSortedStringSet>().allocate(num_chunks_size);
  std::uninitialized_value_construct_n(chunks, num_chunks_size);
  // Own `chunks` immediately so any error return frees them.
  ChunkedSortedStringSet decoded(chunks, num_chunks_size, kMaxChunkSizeLog2);

  LinearSortedStringSet::DecodeState decode_state;
  const LinearSortedStringSet::DecodeOptions linear_options =
      LinearSortedStringSet::DecodeOptions()
          .set_validate(options.validate())
          .set_max_encoded_size(options.max_encoded_chunk_size())
          .set_decode_state(&decode_state);
  size_t expected_chunk_size = 0;
  for (size_t i = 0; i < num_chunks_size; ++i) {
    const size_t begin_index = decode_state.cumulative_size;
    if (absl::Status status = chunks[i].Decode(src, linear_options);
        ABSL_PREDICT_FALSE(!status.ok())) {
      return status;
    }
    if (ABSL_PREDICT_FALSE(chunks[i].empty())) {
      return src.AnnotateStatus(absl::InvalidArgumentError(
          "Malformed ChunkedSortedStringSet encoding "
          "(empty chunk)"));
    }
    if (num_chunks_size > 1) {
      const size_t chunk_size = decode_state.cumulative_size - begin_index;
      if (i == 0) {
        if (ABSL_PREDICT_FALSE(!absl::has_single_bit(chunk_size))) {
          return src.AnnotateStatus(absl::InvalidArgumentError(
              "Malformed ChunkedSortedStringSet encoding "
              "(chunk size is not a power of 2)"));
        }
        expected_chunk_size = chunk_size;
        decoded.num_chunks_and_log2_ = PackNumChunksAndLog2(
            num_chunks_size, absl::countr_zero(chunk_size));
      } else if (i < num_chunks_size - 1) {
        if (ABSL_PREDICT_FALSE(chunk_size != expected_chunk_size)) {
          return src.AnnotateStatus(absl::InvalidArgumentError(
              "Malformed ChunkedSortedStringSet encoding "
              "(inconsistent chunk sizes)"));
        }
      } else {
        if (ABSL_PREDICT_FALSE(chunk_size > expected_chunk_size)) {
          return src.AnnotateStatus(absl::InvalidArgumentError(
              "Malformed ChunkedSortedStringSet encoding "
              "(last chunk larger than previous chunks)"));
        }
      }
    }
  }
  *this = std::move(decoded);
  return absl::OkStatus();
}

template <typename LinearIterator>
ChunkedSortedStringSet::IteratorImpl<LinearIterator>&
ChunkedSortedStringSet::IteratorImpl<LinearIterator>::operator++() {
  ABSL_DCHECK(current_iterator_ != LinearIterator())
      << "Failed precondition of "
         "ChunkedSortedStringSet::IteratorImpl::operator++: "
         "iterator is end()";
  ++current_iterator_;
  if (ABSL_PREDICT_TRUE(current_iterator_ != LinearIterator())) {
    // Staying in the same chunk.
    return *this;
  }
  ABSL_DCHECK(current_chunk_ != chunks_end_)
      << "Failed invariant of ChunkedSortedStringSet::Iterator: "
         "current_chunk_ is end() but current_iterator_ was not";
  ++current_chunk_;
  if (ABSL_PREDICT_FALSE(current_chunk_ == chunks_end_)) {
    // Reached the end.
    return *this;
  }
  // Moving to the next chunk.
  current_iterator_ = GetLinearIterator<LinearIterator>(*current_chunk_);
  return *this;
}

template ChunkedSortedStringSet::IteratorImpl<LinearSortedStringSet::Iterator>&
ChunkedSortedStringSet::IteratorImpl<
    LinearSortedStringSet::Iterator>::operator++();
template ChunkedSortedStringSet::IteratorImpl<
    LinearSortedStringSet::SplitElementIterator>&
ChunkedSortedStringSet::IteratorImpl<
    LinearSortedStringSet::SplitElementIterator>::operator++();

ChunkedSortedStringSet::Builder::Builder(Options options)
    : chunk_size_log2_(absl::countr_zero(options.chunk_size())) {
  ApplySizeHint(options.size_hint());
}

ChunkedSortedStringSet::Builder::Builder(Builder&& that) noexcept
    : chunk_size_log2_(that.chunk_size_log2_),
      chunks_(std::exchange(that.chunks_, {})),
      current_builder_(std::move(that.current_builder_)) {}

ChunkedSortedStringSet::Builder& ChunkedSortedStringSet::Builder::operator=(
    Builder&& that) noexcept {
  chunk_size_log2_ = that.chunk_size_log2_;
  chunks_ = std::exchange(that.chunks_, {});
  current_builder_ = std::move(that.current_builder_);
  return *this;
}

ChunkedSortedStringSet::Builder::~Builder() = default;

void ChunkedSortedStringSet::Builder::Reset(Options options) {
  chunk_size_log2_ = absl::countr_zero(options.chunk_size());
  chunks_.clear();
  current_builder_.Reset();
  ApplySizeHint(options.size_hint());
}

inline void ChunkedSortedStringSet::Builder::ApplySizeHint(size_t size_hint) {
  if (size_hint > 0) {
    chunks_.reserve(((size_hint - 1) >> chunk_size_log2_) + 1);
  }
}

bool ChunkedSortedStringSet::Builder::InsertNext(absl::string_view element) {
  const absl::StatusOr<bool> inserted = TryInsertNext(element);
  ABSL_CHECK_OK(inserted)
      << "Failed precondition of ChunkedSortedStringSet::Builder::InsertNext()";
  return *inserted;
}

template <typename Element,
          std::enable_if_t<std::is_same_v<Element, std::string>, int>>
bool ChunkedSortedStringSet::Builder::InsertNext(Element&& element) {
  // `std::move(element)` is correct and `std::forward<Element>(element)` is not
  // necessary: `Element` is always `std::string`, never an lvalue reference.
  const absl::StatusOr<bool> inserted = TryInsertNext(std::move(element));
  ABSL_CHECK_OK(inserted)
      << "Failed precondition of ChunkedSortedStringSet::Builder::InsertNext()";
  return *inserted;
}

template bool ChunkedSortedStringSet::Builder::InsertNext(
    std::string&& element);

absl::StatusOr<bool> ChunkedSortedStringSet::Builder::TryInsertNext(
    absl::string_view element) {
  return InsertNextImpl(element);
}

template <typename Element,
          std::enable_if_t<std::is_same_v<Element, std::string>, int>>
absl::StatusOr<bool> ChunkedSortedStringSet::Builder::TryInsertNext(
    Element&& element) {
  // `std::move(element)` is correct and `std::forward<Element>(element)` is not
  // necessary: `Element` is always `std::string`, never an lvalue reference.
  return InsertNextImpl(std::move(element));
}

template absl::StatusOr<bool> ChunkedSortedStringSet::Builder::TryInsertNext(
    std::string&& element);

template <typename Element>
absl::StatusOr<bool> ChunkedSortedStringSet::Builder::InsertNextImpl(
    Element&& element) {
  if (ABSL_PREDICT_FALSE(current_builder_.size() ==
                         (size_t{1} << chunk_size_log2_))) {
    if (ABSL_PREDICT_FALSE(element <= current_builder_.last())) {
      if (ABSL_PREDICT_TRUE(element == current_builder_.last())) return false;
      return absl::FailedPreconditionError(absl::StrCat(
          "Elements are not sorted: new \"", absl::CHexEscape(element),
          "\" < last \"", absl::CHexEscape(last()), "\""));
    }
    AddChunk();
  }
  if (absl::StatusOr<bool> inserted =
          current_builder_.TryInsertNext(std::forward<Element>(element));
      ABSL_PREDICT_FALSE(!inserted.ok() || !*inserted)) {
    return inserted;
  }
  return true;
}

ChunkedSortedStringSet ChunkedSortedStringSet::Builder::Build() {
  if (!current_builder_.empty()) AddChunk();
  const size_t num_chunks = chunks_.size();
  if (num_chunks == 0) return ChunkedSortedStringSet();
  ABSL_CHECK_LE(num_chunks, kMaxNumChunks)
      << "Maximum ChunkedSortedStringSet number of chunks exceeded";
  LinearSortedStringSet* const chunks =
      std::allocator<LinearSortedStringSet>().allocate(num_chunks);
  std::uninitialized_move_n(chunks_.data(), num_chunks, chunks);
  chunks_.clear();
  ChunkedSortedStringSet set(chunks, num_chunks, chunk_size_log2_);
  ABSL_DCHECK(empty())
      << "Failed postcondition of ChunkedSortedStringSet::Builder::Build(): "
         "builder should be empty";
  return set;
}

inline void ChunkedSortedStringSet::Builder::AddChunk() {
  chunks_.push_back(current_builder_.Build());
}

}  // namespace riegeli
