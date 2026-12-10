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

#ifndef RIEGELI_CONTAINERS_CHUNKED_SORTED_STRING_SET_H_
#define RIEGELI_CONTAINERS_CHUNKED_SORTED_STRING_SET_H_

#include <stddef.h>

#include <algorithm>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/base/attributes.h"
#include "absl/base/optimization.h"
#include "absl/log/absl_check.h"
#include "absl/numeric/bits.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "riegeli/base/arithmetic.h"
#include "riegeli/base/compact_string.h"
#include "riegeli/base/compare.h"
#include "riegeli/base/dependency.h"
#include "riegeli/base/iterable.h"
#include "riegeli/base/memory_estimator.h"
#include "riegeli/bytes/reader.h"
#include "riegeli/bytes/writer.h"
#include "riegeli/containers/linear_sorted_string_set.h"

namespace riegeli {

// A sorted set of strings, split into chunks, compressed by recognizing shared
// prefixes within each chunk.
//
// `ChunkedSortedStringSet` is optimized for memory usage.
class ChunkedSortedStringSet : public WithCompare<ChunkedSortedStringSet> {
 private:
  template <typename LinearIterator>
  class IteratorImpl;

  // `chunk_size` is a power of 2, so `chunk_size_log2` is in
  // `[0, kMaxChunkSizeLog2]`.
  static constexpr int kMaxChunkSizeLog2 =
      std::numeric_limits<size_t>::digits - 1;
  static constexpr int kLog2Bits = 8;
  static_assert(kMaxChunkSizeLog2 <= (size_t{1} << kLog2Bits) - 1,
                "chunk_size_log2 does not fit in kLog2Bits bits");

  static constexpr size_t kMaxNumChunks = UnsignedMin(
      std::numeric_limits<size_t>::max() >> kLog2Bits,
      std::numeric_limits<size_t>::max() / sizeof(LinearSortedStringSet));

 public:
  class Options {
   public:
    Options() noexcept {}

    Options(const Options& that) = default;
    Options& operator=(const Options& that) = default;

    // Tunes the number of elements encoded together. A larger `chunk_size`
    // reduces memory usage, but the time complexity of lookups is roughly
    // proportional to `chunk_size`.
    //
    // `chunk_size` must be positive. It is rounded down to a power of 2.
    //
    // Default: `kDefaultChunkSize` (16).
    static constexpr size_t kDefaultChunkSize = 16;
    Options& set_chunk_size(size_t chunk_size) & ABSL_ATTRIBUTE_LIFETIME_BOUND {
      ABSL_DCHECK_GT(chunk_size, 0u)
          << "Failed precondition of "
             "ChunkedSortedStringSet::Options::set_chunk_size(): "
             "zero chunk size";
      chunk_size_ = absl::bit_floor(chunk_size);
      return *this;
    }
    Options&& set_chunk_size(size_t chunk_size) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_chunk_size(chunk_size));
    }
    size_t chunk_size() const { return chunk_size_; }

    // Expected final size, or 0 if unknown. This may improve performance and
    // memory usage.
    //
    // If the size hint turns out to not match reality, nothing breaks.
    //
    // Default: 0.
    Options& set_size_hint(size_t size_hint) & ABSL_ATTRIBUTE_LIFETIME_BOUND {
      size_hint_ = size_hint;
      return *this;
    }
    Options&& set_size_hint(size_t size_hint) && ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_size_hint(size_hint));
    }
    size_t size_hint() const { return size_hint_; }

   private:
    size_t chunk_size_ = kDefaultChunkSize;
    size_t size_hint_ = 0;
  };

  using SplitElement = LinearSortedStringSet::SplitElement;
  using SplitElementIterator =
      IteratorImpl<LinearSortedStringSet::SplitElementIterator>;
  class SplitElements;
  class Builder;
  class NextInsertIterator;

  // Options for `Decode()`.
  class DecodeOptions {
   public:
    DecodeOptions() noexcept {}

    DecodeOptions(const DecodeOptions& that) = default;
    DecodeOptions& operator=(const DecodeOptions& that) = default;

    // If `false`, performs partial validation of the structure of data, which
    // is sufficient to prevent undefined behavior when the set is used. The
    // only aspect not validated is that elements are sorted and unique. This is
    // faster. If elements are not sorted and unique, then iteration yields
    // elements in the stored order, and `contains()` may fail to find an
    // element which can be seen during iteration.
    //
    // If `true`, performs full validation of encoded data, including checking
    // that elements are sorted and unique. This is slower. This can be used for
    // parsing untrusted data.
    //
    // Default: `false`.
    DecodeOptions& set_validate(bool validate) & ABSL_ATTRIBUTE_LIFETIME_BOUND {
      validate_ = validate;
      return *this;
    }
    DecodeOptions&& set_validate(bool validate) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_validate(validate));
    }
    bool validate() const { return validate_; }

    // `Decode()` fails if more than `max_num_chunks()` chunks would need to be
    // created. This can be used for parsing untrusted data.
    //
    // Default: the maximum supported number of chunks.
    DecodeOptions& set_max_num_chunks(size_t max_num_chunks) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      max_num_chunks_ = max_num_chunks;
      return *this;
    }
    DecodeOptions&& set_max_num_chunks(size_t max_num_chunks) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_max_num_chunks(max_num_chunks));
    }
    size_t max_num_chunks() const { return max_num_chunks_; }

    // `Decode()` fails if more than `max_encoded_chunk_size()` bytes would need
    // to be allocated for any chunk. This can be used for parsing untrusted
    // data.
    //
    // Default: `CompactString::max_size()`.
    DecodeOptions& set_max_encoded_chunk_size(size_t max_encoded_chunk_size) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      max_encoded_chunk_size_ = max_encoded_chunk_size;
      return *this;
    }
    DecodeOptions&& set_max_encoded_chunk_size(size_t max_encoded_chunk_size) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_max_encoded_chunk_size(max_encoded_chunk_size));
    }
    size_t max_encoded_chunk_size() const { return max_encoded_chunk_size_; }

   private:
    bool validate_ = false;
    size_t max_num_chunks_ = kMaxNumChunks;
    size_t max_encoded_chunk_size_ = CompactString::max_size();
  };

  using value_type = absl::string_view;
  using reference = value_type;
  using const_reference = reference;
  using iterator = IteratorImpl<LinearSortedStringSet::iterator>;
  using const_iterator = iterator;
  using size_type = size_t;
  using difference_type = ptrdiff_t;

  // Creates a set consisting of the given elements. They must be sorted.
  // Consecutive duplicates are inserted only once.
  //
  // The type of `src` must support iteration yielding `absl::string_view`:
  // `for (const absl::string_view element : src)`,
  // e.g. `std::vector<std::string>`.
  //
  // If `Src` supports `size(src)` or random access iteration, its size is
  // automatically used as `Options::size_hint()`.
  template <
      typename Src,
      std::enable_if_t<IsIterableOf<Src, absl::string_view>::value, int> = 0>
  static ChunkedSortedStringSet FromSorted(Src&& src,
                                           Options options = Options());
  static ChunkedSortedStringSet FromSorted(
      std::initializer_list<absl::string_view> src,
      Options options = Options());

  // Creates a set consisting of the given elements. They do not need to be
  // sorted. Duplicates are inserted only once.
  //
  // The type of `src` must support iteration yielding `absl::string_view`:
  // `for (const absl::string_view element : src)`,
  // e.g. `std::vector<std::string>`.
  //
  // If duplicates are expected, `Options::size_hint()` should apply before
  // removing duplicates.
  //
  // If `Src` supports `size(src)` or random access iteration, its size is
  // automatically used as `Options::size_hint()`.
  template <
      typename Src,
      std::enable_if_t<IsIterableOf<Src, absl::string_view>::value, int> = 0>
  static ChunkedSortedStringSet FromUnsorted(Src&& src,
                                             Options options = Options());
  static ChunkedSortedStringSet FromUnsorted(
      std::initializer_list<absl::string_view> src,
      Options options = Options());

  // An empty set.
  ChunkedSortedStringSet() = default;

  // Converts `LinearSortedStringSet` to `ChunkedSortedStringSet`.
  explicit ChunkedSortedStringSet(const LinearSortedStringSet& src);
  explicit ChunkedSortedStringSet(LinearSortedStringSet&& src);

  ChunkedSortedStringSet(const ChunkedSortedStringSet& that);
  ChunkedSortedStringSet& operator=(const ChunkedSortedStringSet& that);

  // The source `ChunkedSortedStringSet` is left empty.
  ChunkedSortedStringSet(ChunkedSortedStringSet&& that) noexcept;
  ChunkedSortedStringSet& operator=(ChunkedSortedStringSet&& that) noexcept;

  ~ChunkedSortedStringSet();

  // Iteration over the set.
  iterator begin() const ABSL_ATTRIBUTE_LIFETIME_BOUND;
  iterator cbegin() const ABSL_ATTRIBUTE_LIFETIME_BOUND;
  iterator end() const ABSL_ATTRIBUTE_LIFETIME_BOUND;
  iterator cend() const ABSL_ATTRIBUTE_LIFETIME_BOUND;

  // Returns a proxy for `ChunkedSortedStringSet` where each element is
  // represented as `SplitElement` rather than `absl::string_view`. This is
  // more efficient but less convenient.
  //
  // The `SplitElements` object is valid while the `ChunkedSortedStringSet` is
  // valid.
  SplitElements split_elements() const ABSL_ATTRIBUTE_LIFETIME_BOUND;

  // Returns `true` if the set consists of a single chunk or is empty.
  // This enables `TheChunk()`.
  bool has_single_chunk() const { return num_chunks() <= 1; }

  // Converts `ChunkedSortedStringSet` to `LinearSortedStringSet` if this is
  // efficient, i.e. if it consists of a single chunk or is empty.
  //
  // Precondition: `has_single_chunk()`.
  LinearSortedStringSet TheChunk() const&;
  LinearSortedStringSet TheChunk() &&;

  // Returns `true` if the set is empty.
  bool empty() const { return chunks_ == nullptr; }

  // Returns the number of elements.
  //
  // Time complexity: `O(chunk_size)`.
  size_t size() const {
    if (chunks_ == nullptr) return 0;
    const size_t last_chunk_index = num_chunks() - 1;
    return (last_chunk_index << chunk_size_log2()) +
           chunks_[last_chunk_index].size();
  }

  // Returns the first element. The set must not be empty.
  absl::string_view first() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
    ABSL_DCHECK(!empty())
        << "Failed precondition of ChunkedSortedStringSet::first(): empty set";
    return chunks_[0].first();
  }

  // Returns the last element. The set must not be empty.
  //
  // Time complexity: `O(chunk_size)`.
  std::string last() const {
    ABSL_DCHECK(!empty())
        << "Failed precondition of ChunkedSortedStringSet::last(): empty set";
    return chunks_[num_chunks() - 1].last();
  }

  // Returns `true` if `element` is present in the set.
  //
  // If `index != nullptr`, sets `*index` to the index of `element` in the set,
  // or to the index where it would be inserted.
  //
  // Time complexity: `O(log(size / chunk_size) + chunk_size)`.
  bool contains(absl::string_view element, size_t* index = nullptr) const;

  friend bool operator==(const ChunkedSortedStringSet& a,
                         const ChunkedSortedStringSet& b) {
    return Equal(a, b);
  }
  friend StrongOrdering RIEGELI_COMPARE(const ChunkedSortedStringSet& a,
                                        const ChunkedSortedStringSet& b) {
    return Compare(a, b);
  }

  template <typename HashState>
  friend HashState AbslHashValue(HashState hash_state,
                                 const ChunkedSortedStringSet& self) {
    return self.HashValue(std::move(hash_state));
  }

  // Supports `MemoryEstimator`.
  template <typename MemoryEstimator>
  friend void RiegeliRegisterSubobjects(const ChunkedSortedStringSet* self,
                                        MemoryEstimator& memory_estimator) {
    if (self->chunks_ != nullptr) {
      const size_t num_chunks = self->num_chunks();
      memory_estimator.RegisterDynamicMemory(
          self->chunks_, num_chunks * sizeof(LinearSortedStringSet));
      memory_estimator.RegisterSubobjects(self->chunks_,
                                          self->chunks_ + num_chunks);
    }
  }

  // Returns the size of data that would be written by `Encode()`.
  size_t EncodedSize() const;

  // Encodes the set to a sequence of bytes.
  //
  // As for now the encoding is not guaranteed to not change in future.
  // Please ask qrczak@google.com if you need stability.
  template <typename Dest,
            std::enable_if_t<TargetRefSupportsDependency<Writer*, Dest>::value,
                             int> = 0>
  absl::Status Encode(Dest&& dest) const;

  // Decodes the set from the encoded form.
  template <typename Src,
            std::enable_if_t<TargetRefSupportsDependency<Reader*, Src>::value,
                             int> = 0>
  absl::Status Decode(Src&& src, DecodeOptions options = DecodeOptions());

 private:
  struct CompareFirst {
    StrongOrdering operator()(const LinearSortedStringSet* current) const {
      return riegeli::Compare(current->first(), element);
    }
    absl::string_view element;
  };

  static size_t PackNumChunksAndLog2(size_t num_chunks, int chunk_size_log2) {
    ABSL_DCHECK_LE(num_chunks, kMaxNumChunks)
        << "Maximum ChunkedSortedStringSet number of chunks exceeded";
    ABSL_DCHECK_GE(chunk_size_log2, 0);
    ABSL_DCHECK_LE(chunk_size_log2, kMaxChunkSizeLog2);
    return (num_chunks << kLog2Bits) | static_cast<size_t>(chunk_size_log2);
  }

  size_t num_chunks() const { return num_chunks_and_log2_ >> kLog2Bits; }
  int chunk_size_log2() const {
    return static_cast<int>(num_chunks_and_log2_ &
                            ((size_t{1} << kLog2Bits) - 1));
  }

  static LinearSortedStringSet* CopyChunks(const LinearSortedStringSet* src,
                                           size_t num_chunks);
  static void DestroyChunks(LinearSortedStringSet* chunks, size_t num_chunks);
  static void DestroyChunksSlow(LinearSortedStringSet* chunks,
                                size_t num_chunks);

  template <typename LinearIterator>
  static LinearIterator GetLinearIterator(const LinearSortedStringSet& set);

  explicit ChunkedSortedStringSet(LinearSortedStringSet* chunks,
                                  size_t num_chunks, int chunk_size_log2);

  bool ContainsImpl(absl::string_view element) const;
  bool ContainsWithIndexImpl(absl::string_view element, size_t& index) const;
  static bool Equal(const ChunkedSortedStringSet& a,
                    const ChunkedSortedStringSet& b);
  static StrongOrdering Compare(const ChunkedSortedStringSet& a,
                                const ChunkedSortedStringSet& b);
  template <typename HashState>
  HashState HashValue(HashState hash_state) const;

  absl::Status EncodeImpl(Writer& dest) const;
  absl::Status DecodeImpl(Reader& src, DecodeOptions options);

  // If the set is empty, `chunks_ == nullptr` and `num_chunks_and_log2_ == 0`.
  //
  // Invariants of a non-empty set:
  //  * `1 <= num_chunks() <= kMaxNumChunks`.
  //  * `chunk_size_log2() <= kMaxChunkSizeLog2`.
  //  * `chunks_` points to an array of `num_chunks()` non-empty
  //    `LinearSortedStringSet` objects allocated with
  //    `std::allocator<LinearSortedStringSet>()`.
  //  * Each chunk except the last one has `size_t{1} << chunk_size_log2()`
  //    elements, and the last chunk has at most that many.
  //
  // TODO: Consider storing a single chunk inline in a union with
  // `chunks_` inside the 16-byte object. This would save an 8-byte allocation
  // for single-chunk sets, at the cost of an extra branch in all operations
  // and larger code.
  LinearSortedStringSet* chunks_ = nullptr;
  size_t num_chunks_and_log2_ = 0;
};

// Iterates over a `ChunkedSortedStringSet` in the sorted order.
template <typename LinearIterator>
class ChunkedSortedStringSet::IteratorImpl
    : public WithEqual<IteratorImpl<LinearIterator>> {
 public:
  // `iterator_concept` is only `std::input_iterator_tag` because the
  // `std::forward_iterator` requirement and above require references to remain
  // valid while the range exists.
  using iterator_concept = std::input_iterator_tag;
  // `iterator_category` is only `std::input_iterator_tag` also because the
  // `LegacyForwardIterator` requirement and above require `reference` to be
  // a true reference type.
  using iterator_category = std::input_iterator_tag;
  using value_type = typename LinearIterator::value_type;
  using reference = value_type;
  using pointer = ArrowProxy<reference>;
  using difference_type = ptrdiff_t;

  // A sentinel value, equal to `end()`.
  IteratorImpl() = default;

  IteratorImpl(const IteratorImpl& that) = default;
  IteratorImpl& operator=(const IteratorImpl& that) = default;

  IteratorImpl(IteratorImpl&& that) noexcept = default;
  IteratorImpl& operator=(IteratorImpl&& that) noexcept = default;

  // Returns the current element.
  //
  // The `value_type` is valid until the next non-const operation on this
  // `IteratorImpl` because data behind the `value_type` are conditionally owned
  // by the `IteratorImpl`, except that the last `value_type` remains valid
  // while the iterator is moved to `end()`.
  reference operator*() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
    ABSL_DCHECK(current_iterator_ != LinearIterator())
        << "Failed precondition of "
           "ChunkedSortedStringSet::IteratorImpl::operator*: "
           "iterator is end()";
    return *current_iterator_;
  }

  pointer operator->() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
    ABSL_DCHECK(current_iterator_ != LinearIterator())
        << "Failed precondition of "
           "ChunkedSortedStringSet::IteratorImpl::operator->: "
           "iterator is end()";
    return pointer(**this);
  }

  IteratorImpl& operator++();
  IteratorImpl operator++(int) {
    const IteratorImpl tmp = *this;
    ++*this;
    return tmp;
  }

  // Iterators can be compared even if they are associated with different
  // `ChunkedSortedStringSet` objects. All `end()` values are equal, while all
  // other values are not equal.
  friend bool operator==(const IteratorImpl& a, const IteratorImpl& b) {
    return a.current_iterator_ == b.current_iterator_;
  }

 private:
  friend class ChunkedSortedStringSet;  // For `IteratorImpl()`.

  explicit IteratorImpl(const ChunkedSortedStringSet* set)
      : current_iterator_(
            set->chunks_ == nullptr
                ? LinearIterator()
                : GetLinearIterator<LinearIterator>(set->chunks_[0])),
        current_chunk_(set->chunks_),
        chunks_end_(set->chunks_ + set->num_chunks()) {}

  // Invariant:
  //    when `current_chunk_ == chunks_end_`,
  //        `current_iterator_ == LinearIterator()`
  LinearIterator current_iterator_;
  const LinearSortedStringSet* current_chunk_ = nullptr;
  const LinearSortedStringSet* chunks_end_ = nullptr;
};

// A proxy for `ChunkedSortedStringSet` where each element is represented as
// `SplitElement` rather than `absl::string_view`. This is more efficient but
// less convenient.
class ChunkedSortedStringSet::SplitElements {
 public:
  using value_type = SplitElement;
  using reference = value_type;
  using const_reference = reference;
  using iterator = SplitElementIterator;
  using const_iterator = iterator;
  using size_type = size_t;
  using difference_type = ptrdiff_t;

  SplitElements(const SplitElements& that) = default;
  SplitElements& operator=(const SplitElements& that) = default;

  // Iteration over the set.
  //
  // The `SplitElementIterator` is valid while the `ChunkedSortedStringSet` is
  // valid. The `SplitElements` object does not need to be kept valid.
  SplitElementIterator begin() const { return SplitElementIterator(set_); }
  SplitElementIterator cbegin() const { return begin(); }
  SplitElementIterator end() const { return SplitElementIterator(); }
  SplitElementIterator cend() const { return end(); }

 private:
  friend class ChunkedSortedStringSet;  // For `SplitElements()`.

  explicit SplitElements(const ChunkedSortedStringSet* set) : set_(set) {}

  const ChunkedSortedStringSet* set_;
};

// Builds a `ChunkedSortedStringSet` from a sorted sequence of strings.
class ChunkedSortedStringSet::Builder {
 public:
  // Begins with an empty set.
  explicit Builder(Options options = Options());

  Builder(Builder&& that) noexcept;
  Builder& operator=(Builder&& that) noexcept;

  ~Builder();

  // Makes `*this` equivalent to a newly constructed `Builder`.
  ABSL_ATTRIBUTE_REINITIALIZES void Reset(Options options = Options());

  // Returns an output iterator which inserts elements to this `Builder`.
  // Consecutive duplicates are inserted only once.
  //
  // Each inserted element must be greater than or equal to the last inserted
  // element.
  //
  // Inserting with a `NextInsertIterator` is equivalent to calling
  // `InsertNext()`. In particular if multiple iterators and explicit
  // `InsertNext()` calls are used together, then their combined element
  // sequence must be ordered.
  NextInsertIterator NextInserter();

  // Inserts an element. Consecutive duplicates are inserted only once.
  //
  // Precondition: `element` is greater than or equal to the last inserted
  // element.
  //
  // Returns `true` if `element` was inserted, or `false` if it is equal to the
  // last inserted element.
  //
  // If `std::string&&` is passed, it is moved only if the result is `true`.
  //
  // `std::string&&` is accepted with a template to avoid implicit conversions
  // to `std::string` which can be ambiguous against `absl::string_view`
  // (e.g. `const char*`).
  bool InsertNext(absl::string_view element);
  template <typename Element,
            std::enable_if_t<std::is_same_v<Element, std::string>, int> = 0>
  bool InsertNext(Element&& element);

  // Inserts an element. Elements out of order are skipped.
  //
  // Returns `true` if `element` was inserted, `false` if it is equal to the
  // last inserted element, or `absl::FailedPreconditionError()` if it is less
  // than the last inserted element.
  //
  // If `std::string&&` is passed, it is moved only if the result is `true`.
  //
  // `std::string&&` is accepted with a template to avoid implicit conversions
  // to `std::string` which can be ambiguous against `absl::string_view`
  // (e.g. `const char*`).
  absl::StatusOr<bool> TryInsertNext(absl::string_view element);
  template <typename Element,
            std::enable_if_t<std::is_same_v<Element, std::string>, int> = 0>
  absl::StatusOr<bool> TryInsertNext(Element&& element);

  // Returns `true` if the set is empty.
  bool empty() const { return chunks_.empty() && current_builder_.empty(); }

  // Returns the number of elements.
  size_t size() const {
    return (chunks_.size() << chunk_size_log2_) + current_builder_.size();
  }

  // Returns the last inserted element. The set must not be empty.
  absl::string_view last() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
    ABSL_DCHECK(!empty())
        << "Failed precondition of ChunkedSortedStringSet::Builder::last(): "
           "empty set";
    return current_builder_.last();
  }

  // Builds the `ChunkedSortedStringSet` and resets the `Builder` to empty
  // state.
  ChunkedSortedStringSet Build();

 private:
  void ApplySizeHint(size_t size_hint);
  void AddChunk();

  // This template is defined and used only in chunked_sorted_string_set.cc.
  template <typename Element>
  absl::StatusOr<bool> InsertNextImpl(Element&& element);

  int chunk_size_log2_;
  std::vector<LinearSortedStringSet> chunks_;
  LinearSortedStringSet::Builder current_builder_;
};

// Inserts elements to a `ChunkedSortedStringSet::Builder`. Consecutive
// duplicates are inserted only once.
//
// Each inserted element must be greater than or equal to the last inserted
// element.
class ChunkedSortedStringSet::NextInsertIterator {
 public:
  using iterator_concept = std::output_iterator_tag;
  using iterator_category = std::output_iterator_tag;
  using value_type = absl::string_view;
  using pointer = void;
  using difference_type = ptrdiff_t;

  class reference {
   public:
    // Inserts the next element.
    //
    // `std::string&&` is accepted with a template to avoid implicit conversions
    // to `std::string` which can be ambiguous against `absl::string_view`
    // (e.g. `const char*`).
    const reference& operator=(absl::string_view element) const {
      builder_->InsertNext(element);
      return *this;
    }
    template <typename Element,
              std::enable_if_t<std::is_same_v<Element, std::string>, int> = 0>
    const reference& operator=(Element&& element) const {
      // `std::move(element)` is correct and `std::forward<Element>(element)` is
      // not necessary: `Element` is always `std::string`, never an lvalue
      // reference.
      builder_->InsertNext(std::move(element));
      return *this;
    }

   private:
    friend class NextInsertIterator;
    explicit reference(Builder* builder) : builder_(builder) {}
    Builder* builder_;
  };

  // A sentinel value.
  NextInsertIterator() = default;

  NextInsertIterator(const NextInsertIterator& that) = default;
  NextInsertIterator& operator=(const NextInsertIterator& that) = default;

  reference operator*() const {
    ABSL_DCHECK(builder_ != nullptr)
        << "Failed precondition of NextInsertIterator::operator*: "
           "iterator is sentinel";
    return reference(builder_);
  }

  NextInsertIterator& operator++() { return *this; }
  NextInsertIterator operator++(int) { return ++*this; }

  Builder* builder() const { return builder_; }

 private:
  friend class Builder;  // For `NextInsertIterator()`.

  explicit NextInsertIterator(Builder* builder) : builder_(builder) {}

  Builder* builder_ = nullptr;
};

// Implementation details follow.

template <typename Src,
          std::enable_if_t<IsIterableOf<Src, absl::string_view>::value, int>>
ChunkedSortedStringSet ChunkedSortedStringSet::FromSorted(Src&& src,
                                                          Options options) {
  using std::begin;
  auto iter = begin(src);
  using std::end;
  auto end_iter = end(src);
  if constexpr (IterableHasSize<Src>::value) {
    using std::size;
    options.set_size_hint(size(src));
  } else if constexpr (IsRandomAccessIterable<Src>::value) {
    options.set_size_hint(std::distance(iter, end_iter));
  }
  ChunkedSortedStringSet::Builder builder(options);
  for (; iter != end_iter; ++iter) {
    builder.InsertNext(*MaybeMakeMoveIterator<Src>(iter));
  }
  return builder.Build();
}

template <typename Src,
          std::enable_if_t<IsIterableOf<Src, absl::string_view>::value, int>>
inline ChunkedSortedStringSet ChunkedSortedStringSet::FromUnsorted(
    Src&& src, Options options) {
  using std::begin;
  auto iter = begin(src);
  using std::end;
  auto end_iter = end(src);
  if constexpr (IterableHasSize<Src>::value) {
    using std::size;
    options.set_size_hint(size(src));
  } else if constexpr (IsRandomAccessIterable<Src>::value) {
    options.set_size_hint(std::distance(iter, end_iter));
  }
  using SrcIterator = decltype(iter);
  std::vector<SrcIterator> iterators;
  iterators.reserve(options.size_hint());
  for (; iter != end_iter; ++iter) iterators.push_back(iter);
  std::sort(iterators.begin(), iterators.end(),
            [](const SrcIterator& a, const SrcIterator& b) {
              return absl::string_view(*a) < absl::string_view(*b);
            });

  options.set_size_hint(iterators.size());
  ChunkedSortedStringSet::Builder builder(options);
  for (const SrcIterator& iter : iterators) {
    builder.InsertNext(*MaybeMakeMoveIterator<Src>(iter));
  }
  return builder.Build();
}

inline void ChunkedSortedStringSet::DestroyChunks(LinearSortedStringSet* chunks,
                                                  size_t num_chunks) {
  if (chunks != nullptr) DestroyChunksSlow(chunks, num_chunks);
}

inline ChunkedSortedStringSet::ChunkedSortedStringSet(
    ChunkedSortedStringSet&& that) noexcept
    : chunks_(std::exchange(that.chunks_, nullptr)),
      num_chunks_and_log2_(std::exchange(that.num_chunks_and_log2_, 0)) {}

inline ChunkedSortedStringSet& ChunkedSortedStringSet::operator=(
    ChunkedSortedStringSet&& that) noexcept {
  DestroyChunks(std::exchange(chunks_, std::exchange(that.chunks_, nullptr)),
                std::exchange(num_chunks_and_log2_,
                              std::exchange(that.num_chunks_and_log2_, 0)) >>
                    kLog2Bits);
  return *this;
}

inline ChunkedSortedStringSet::~ChunkedSortedStringSet() {
  DestroyChunks(chunks_, num_chunks());
}

inline ChunkedSortedStringSet::iterator ChunkedSortedStringSet::begin() const
    ABSL_ATTRIBUTE_LIFETIME_BOUND {
  return iterator(this);
}

inline ChunkedSortedStringSet::iterator ChunkedSortedStringSet::cbegin() const
    ABSL_ATTRIBUTE_LIFETIME_BOUND {
  return begin();
}

inline ChunkedSortedStringSet::iterator ChunkedSortedStringSet::end() const
    ABSL_ATTRIBUTE_LIFETIME_BOUND {
  return iterator();
}

inline ChunkedSortedStringSet::iterator ChunkedSortedStringSet::cend() const
    ABSL_ATTRIBUTE_LIFETIME_BOUND {
  return end();
}

inline bool ChunkedSortedStringSet::contains(absl::string_view element,
                                             size_t* index) const {
  if (index == nullptr) {
    return ContainsImpl(element);
  } else {
    return ContainsWithIndexImpl(element, *index);
  }
}

inline ChunkedSortedStringSet::SplitElements
ChunkedSortedStringSet::split_elements() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
  return SplitElements(this);
}

template <>
inline LinearSortedStringSet::Iterator
ChunkedSortedStringSet::GetLinearIterator<LinearSortedStringSet::Iterator>(
    const LinearSortedStringSet& set) {
  return set.cbegin();
}

template <>
inline LinearSortedStringSet::SplitElementIterator ChunkedSortedStringSet::
    GetLinearIterator<LinearSortedStringSet::SplitElementIterator>(
        const LinearSortedStringSet& set) {
  return set.split_elements().cbegin();
}

template <typename HashState>
HashState ChunkedSortedStringSet::HashValue(HashState hash_state) const {
  size_t size = 0;
  for (const absl::string_view element : *this) {
    hash_state = HashState::combine(std::move(hash_state), element);
    ++size;
  }
  return HashState::combine(std::move(hash_state), size);
}

template <
    typename Dest,
    std::enable_if_t<TargetRefSupportsDependency<Writer*, Dest>::value, int>>
inline absl::Status ChunkedSortedStringSet::Encode(Dest&& dest) const {
  DependencyRef<Writer*, Dest> dest_dep(std::forward<Dest>(dest));
  if (dest_dep.IsOwning()) dest_dep->SetWriteSizeHint(EncodedSize());
  absl::Status status = EncodeImpl(*dest_dep);
  if (dest_dep.IsOwning()) {
    if (ABSL_PREDICT_FALSE(!dest_dep->Close())) {
      status.Update(dest_dep->status());
    }
  }
  return status;
}

template <
    typename Src,
    std::enable_if_t<TargetRefSupportsDependency<Reader*, Src>::value, int>>
inline absl::Status ChunkedSortedStringSet::Decode(Src&& src,
                                                   DecodeOptions options) {
  DependencyRef<Reader*, Src> src_dep(std::forward<Src>(src));
  if (src_dep.IsOwning()) src_dep->SetReadAllHint(true);
  absl::Status status = DecodeImpl(*src_dep, options);
  if (src_dep.IsOwning()) {
    if (ABSL_PREDICT_TRUE(status.ok())) src_dep->VerifyEnd();
    if (ABSL_PREDICT_FALSE(!src_dep->Close())) status.Update(src_dep->status());
  }
  return status;
}

extern template ChunkedSortedStringSet::IteratorImpl<
    LinearSortedStringSet::Iterator>&
ChunkedSortedStringSet::IteratorImpl<
    LinearSortedStringSet::Iterator>::operator++();
extern template ChunkedSortedStringSet::IteratorImpl<
    LinearSortedStringSet::SplitElementIterator>&
ChunkedSortedStringSet::IteratorImpl<
    LinearSortedStringSet::SplitElementIterator>::operator++();

inline ChunkedSortedStringSet::NextInsertIterator
ChunkedSortedStringSet::Builder::NextInserter() {
  return NextInsertIterator(this);
}

extern template bool ChunkedSortedStringSet::Builder::InsertNext(
    std::string&& element);

extern template absl::StatusOr<bool>
ChunkedSortedStringSet::Builder::TryInsertNext(std::string&& element);

}  // namespace riegeli

#endif  // RIEGELI_CONTAINERS_CHUNKED_SORTED_STRING_SET_H_
