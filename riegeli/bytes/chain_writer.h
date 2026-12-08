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

#ifndef RIEGELI_BYTES_CHAIN_WRITER_H_
#define RIEGELI_BYTES_CHAIN_WRITER_H_

#include <stddef.h>
#include <stdint.h>

#include <limits>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "absl/base/attributes.h"
#include "absl/log/absl_check.h"
#include "absl/strings/cord.h"
#include "absl/strings/string_view.h"
#include "riegeli/base/arithmetic.h"
#include "riegeli/base/chain.h"
#include "riegeli/base/dependency.h"
#include "riegeli/base/external_ref.h"
#include "riegeli/base/initializer.h"
#include "riegeli/base/maker.h"
#include "riegeli/base/moving_dependency.h"
#include "riegeli/base/object.h"
#include "riegeli/bytes/byte_fill.h"
#include "riegeli/bytes/types.h"
#include "riegeli/bytes/writer.h"

namespace riegeli {

template <typename Src>
class ChainReader;
class Reader;

// Template parameter independent part of `ChainWriter`.
class ChainWriterBase : public Writer {
 public:
  class Options {
   public:
    Options() noexcept {}

    Options(const Options& that) = default;
    Options& operator=(const Options& that) = default;

    // If `false`, replaces existing contents of the destination, clearing it
    // first.
    //
    // If `true`, appends to existing contents of the destination.
    //
    // Default: `false`.
    Options& set_append(bool append) & ABSL_ATTRIBUTE_LIFETIME_BOUND {
      append_ = append;
      return *this;
    }
    Options&& set_append(bool append) && ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_append(append));
    }
    bool append() const { return append_; }

    // Minimal size of a block of allocated data.
    //
    // This is used initially, while the destination is small.
    //
    // Default: `kDefaultMinBlockSize` (512).
    static constexpr size_t kDefaultMinBlockSize =
        Chain::Options::kDefaultMinBlockSize;
    Options& set_min_block_size(size_t min_block_size) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      min_block_size_ = UnsignedMin(min_block_size, uint32_t{1} << 31);
      return *this;
    }
    Options&& set_min_block_size(size_t min_block_size) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_min_block_size(min_block_size));
    }
    size_t min_block_size() const { return min_block_size_; }

    // Maximal size of a block of allocated data.
    //
    // This is for performance tuning, not a guarantee: does not apply to
    // objects allocated separately and then written to this `ChainWriter`.
    //
    // Default: `kDefaultMaxBlockSize` (64K).
    static constexpr size_t kDefaultMaxBlockSize =
        Chain::Options::kDefaultMaxBlockSize;
    Options& set_max_block_size(size_t max_block_size) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      ABSL_DCHECK_GT(max_block_size, 0u)
          << "Failed precondition of "
             "ChainWriterBase::Options::set_max_block_size(): "
             "zero block size";
      max_block_size_ = UnsignedMin(max_block_size, uint32_t{1} << 31);
      return *this;
    }
    Options&& set_max_block_size(size_t max_block_size) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_max_block_size(max_block_size));
    }
    size_t max_block_size() const { return max_block_size_; }

    // A shortcut for `set_min_block_size(block_size)` with
    // `set_max_block_size(block_size)`.
    Options& set_block_size(size_t block_size) & ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return set_min_block_size(block_size).set_max_block_size(block_size);
    }
    Options&& set_block_size(size_t block_size) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_block_size(block_size));
    }

   private:
    bool append_ = false;
    // Use `uint32_t` instead of `size_t` to reduce the object size.
    uint32_t min_block_size_ = uint32_t{kDefaultMinBlockSize};
    uint32_t max_block_size_ = uint32_t{kDefaultMaxBlockSize};
  };

  // Returns the `Chain` being written to. Unchanged by `Close()`.
  virtual Chain* DestChain() const ABSL_ATTRIBUTE_LIFETIME_BOUND = 0;
  Chain& Digest() ABSL_ATTRIBUTE_LIFETIME_BOUND {
    Flush();
    return *DestChain();
  }

  bool SupportsRandomAccess() override { return true; }
  bool SupportsReadMode() override { return true; }

 protected:
  explicit ChainWriterBase(Closed) noexcept : Writer(kClosed) {}

  explicit ChainWriterBase(Options options);

  ChainWriterBase(ChainWriterBase&& that) noexcept;
  ChainWriterBase& operator=(ChainWriterBase&& that) noexcept;

  void Reset(Closed);
  void Reset(Options options);
  void Initialize(Chain* dest, bool append);

  void Done() override;
  void SetWriteSizeHintImpl(std::optional<Position> write_size_hint) override;
  bool PushSlow(size_t min_length, size_t recommended_length) override;
  using Writer::WriteSlow;
  bool WriteSlow(ExternalRef src) override;
  bool WriteSlow(const Chain& src) override;
  bool WriteSlow(Chain&& src) override;
  bool WriteSlow(const absl::Cord& src) override;
  bool WriteSlow(absl::Cord&& src) override;
  bool WriteSlow(ByteFill src) override;
  bool FlushImpl(FlushType flush_type) override;
  bool SeekSlow(Position new_pos) override;
  std::optional<Position> SizeImpl() override;
  bool TruncateImpl(Position new_size) override;
  Reader* ReadModeImpl(Position initial_pos) override;

 private:
  static constexpr size_t kMaxPosition = std::numeric_limits<size_t>::max();

  // Discards uninitialized space from the end of `dest`, so that it contains
  // only actual data written. Ensures that data which follow the current
  // position are separated in `*tail_`.
  void SyncBuffer(Chain& dest);

  // Appends uninitialized space to `dest`.
  void MakeBuffer(Chain& dest, size_t min_length = 0,
                  size_t recommended_length = 0);

  // Moves `length` of data from the beginning of `*tail_` to the end of `dest`.
  void MoveFromTail(size_t length, Chain& dest);

  // Moves `length` of data from the end of `dest` to the beginning of `*tail_`.
  void MoveToTail(size_t length, Chain& dest);

  // Returns `true` if data which follow the current position are appended to
  // `dest`.
  bool HasAppendedTail(const Chain& dest) const;

  // Moves data which follow the current position from being appended to `dest`
  // to being separated in `*tail_`.
  void ExtractTail(Chain& dest);

  // Moves data which follow the current position from being separated in
  // `*tail_` to being appended to `dest`.
  void AppendTail(Chain& dest);

  // Removes a prefix of `*tail_` of the given `length`, staturated at clearing
  // the whole `*tail_`.
  void ShrinkTail(size_t length);

  Chain::Options options_;

  // If `limit_pos() < DestChain()->size()`, then data after the current
  // position are appended to `*DestChain()`, buffer pointers are `nullptr`,
  // and `tail_ == nullptr || tail_->empty()`.
  //
  // Otherwise, if `limit_pos() == DestChain()->size() && tail_ != nullptr`,
  // data after the current position are separated in `*tail_`, ignoring a
  // prefix of `*tail_` with length `start_to_cursor()`, saturated at ignoring
  // the whole `*tail_` (the ignored prefix is being overwritten with buffered
  // data).
  //
  // Otherwise `limit_pos() == DestChain()->size() && tail_ == nullptr`, and
  // there are no data after the current position.
  //
  // `tail_` is stored behind `std::unique_ptr` to reduce the object size in the
  // common case when random access is not used.
  std::unique_ptr<Chain> tail_;

  AssociatedReader<ChainReader<const Chain*>> associated_reader_;

  // Invariants if `ok()`:
  //   `limit() == nullptr || limit() == DestChain()->blocks().back().data() +
  //                                     DestChain()->blocks().back().size()`
  //   `limit_pos() <= DestChain()->size()`
  //   if `limit_pos() < DestChain()->size()` then
  //       `start() == nullptr && (tail_ == nullptr || tail_->empty())`
};

// A `Writer` which writes to a `Chain`. If `Options::append()` is `false`
// (the default), replaces existing contents of the `Chain`, clearing it first.
// If `Options::append()` is `true`, appends to existing contents of the
// `Chain`.
//
// It supports `Seek()` and `ReadMode()`.
//
// The `Dest` template parameter specifies the type of the object providing and
// possibly owning the `Chain` being written to. `Dest` must support
// `Dependency<Chain*, Dest>`, e.g. `Chain*` (not owned, default),
// `Chain` (owned), `Any<Chain*>` (maybe owned).
//
// By relying on CTAD the template argument can be deduced as `Chain` if there
// are no constructor arguments or the only argument is `Options`, otherwise as
// `TargetT` of the type of the first constructor argument, except that CTAD
// is deleted if the first constructor argument is a `Chain&` or `const Chain&`
// (to avoid writing to an unintentionally separate copy of an existing object).
//
//
// The `Chain` must not be accessed until the `ChainWriter` is closed or no
// longer used, except that it is allowed to read the `Chain` immediately after
// `Flush()`.
template <typename Dest = Chain*>
class ChainWriter : public ChainWriterBase {
 public:
  // Creates a closed `ChainWriter`.
  explicit ChainWriter(Closed) noexcept : ChainWriterBase(kClosed) {}

  // Will write to the `Chain` provided by `dest`.
  explicit ChainWriter(Initializer<Dest> dest, Options options = Options());

  // Will write to an owned `Chain` which can be accessed by `dest()`.
  // This constructor is present only if `Dest` is `Chain`.
  template <typename DependentDest = Dest,
            std::enable_if_t<std::is_same_v<DependentDest, Chain>, int> = 0>
  explicit ChainWriter(Options options = Options());

  ChainWriter(ChainWriter&& that) = default;
  ChainWriter& operator=(ChainWriter&& that) = default;

  // Makes `*this` equivalent to a newly constructed `ChainWriter`. This avoids
  // constructing a temporary `ChainWriter` and moving from it.
  ABSL_ATTRIBUTE_REINITIALIZES void Reset(Closed);
  ABSL_ATTRIBUTE_REINITIALIZES void Reset(Initializer<Dest> dest,
                                          Options options = Options());
  template <typename DependentDest = Dest,
            std::enable_if_t<std::is_same_v<DependentDest, Chain>, int> = 0>
  ABSL_ATTRIBUTE_REINITIALIZES void Reset(Options options = Options());

  // Returns the object providing and possibly owning the `Chain` being written
  // to. Unchanged by `Close()`.
  Dest& dest() ABSL_ATTRIBUTE_LIFETIME_BOUND { return dest_.manager(); }
  const Dest& dest() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
    return dest_.manager();
  }
  Chain* DestChain() const ABSL_ATTRIBUTE_LIFETIME_BOUND override {
    return dest_.get();
  }

 private:
  class Mover;

  // The object providing and possibly owning the `Chain` being written to, with
  // uninitialized space appended (possibly empty); `cursor()` points to the
  // uninitialized space, except that it can be `nullptr` if the uninitialized
  // space is empty.
  MovingDependency<Chain*, Dest, Mover> dest_;
};

explicit ChainWriter(Closed) -> ChainWriter<DeleteCtad<Closed>>;
template <typename Dest>
explicit ChainWriter(
    Dest&& dest, ChainWriterBase::Options options = ChainWriterBase::Options())
    -> ChainWriter<std::conditional_t<
        std::conjunction_v<
            std::is_lvalue_reference<Dest>,
            std::is_convertible<std::remove_reference_t<Dest>*, const Chain*>>,
        DeleteCtad<Dest&&>, TargetT<Dest>>>;
explicit ChainWriter(ChainWriterBase::Options options =
                         ChainWriterBase::Options()) -> ChainWriter<Chain>;

// Implementation details follow.

inline ChainWriterBase::ChainWriterBase(Options options)
    : options_(Chain::Options()
                   .set_min_block_size(options.min_block_size())
                   .set_max_block_size(options.max_block_size())) {}

inline ChainWriterBase::ChainWriterBase(ChainWriterBase&& that) noexcept
    : Writer(static_cast<Writer&&>(that)),
      options_(that.options_),
      tail_(std::move(that.tail_)),
      associated_reader_(std::move(that.associated_reader_)) {}

inline ChainWriterBase& ChainWriterBase::operator=(
    ChainWriterBase&& that) noexcept {
  Writer::operator=(static_cast<Writer&&>(that));
  options_ = that.options_;
  tail_ = std::move(that.tail_);
  associated_reader_ = std::move(that.associated_reader_);
  return *this;
}

inline void ChainWriterBase::Reset(Closed) {
  Writer::Reset(kClosed);
  options_ = Chain::Options();
  tail_.reset();
  associated_reader_.Reset();
}

inline void ChainWriterBase::Reset(Options options) {
  Writer::Reset();
  options_ = Chain::Options()
                 .set_min_block_size(options.min_block_size())
                 .set_max_block_size(options.max_block_size());
  if (tail_ != nullptr) tail_->Clear();
  associated_reader_.Reset();
}

inline void ChainWriterBase::Initialize(Chain* dest, bool append) {
  ABSL_DCHECK(dest != nullptr)
      << "Failed precondition of ChainWriter: null Chain pointer";
  if (append) {
    set_start_pos(dest->size());
  } else {
    dest->Clear();
  }
}

template <typename Dest>
class ChainWriter<Dest>::Mover {
 public:
  static auto member() { return &ChainWriter::dest_; }

  explicit Mover(ChainWriter& self, ChainWriter& that)
      : uses_buffer_(self.start() != nullptr),
        start_to_cursor_(self.start_to_cursor()) {
    if (uses_buffer_) {
      ABSL_DCHECK(that.dest_->blocks().back().data() +
                      that.dest_->blocks().back().size() ==
                  self.limit())
          << "ChainWriter destination changed unexpectedly";
      ABSL_DCHECK_EQ(that.dest_->size(), self.limit_pos())
          << "ChainWriter destination changed unexpectedly";
    }
  }

  void Done(ChainWriter& self) {
    if (uses_buffer_) {
      const size_t buffer_size =
          self.dest_->size() - IntCast<size_t>(self.start_pos());
      const absl::string_view last_block = self.dest_->blocks().back();
      self.set_buffer(const_cast<char*>(last_block.data() + last_block.size()) -
                          buffer_size,
                      buffer_size, start_to_cursor_);
    }
  }

 private:
  bool uses_buffer_;
  size_t start_to_cursor_;
};

template <typename Dest>
inline ChainWriter<Dest>::ChainWriter(Initializer<Dest> dest, Options options)
    : ChainWriterBase(options), dest_(std::move(dest)) {
  Initialize(dest_.get(), options.append());
}

template <typename Dest>
template <typename DependentDest,
          std::enable_if_t<std::is_same_v<DependentDest, Chain>, int>>
inline ChainWriter<Dest>::ChainWriter(Options options)
    : ChainWriter(riegeli::Maker(), options) {}

template <typename Dest>
inline void ChainWriter<Dest>::Reset(Closed) {
  ChainWriterBase::Reset(kClosed);
  dest_.Reset();
}

template <typename Dest>
inline void ChainWriter<Dest>::Reset(Initializer<Dest> dest, Options options) {
  ChainWriterBase::Reset(options);
  dest_.Reset(std::move(dest));
  Initialize(dest_.get(), options.append());
}

template <typename Dest>
template <typename DependentDest,
          std::enable_if_t<std::is_same_v<DependentDest, Chain>, int>>
inline void ChainWriter<Dest>::Reset(Options options) {
  Reset(riegeli::Maker(), options);
}

}  // namespace riegeli

#endif  // RIEGELI_BYTES_CHAIN_WRITER_H_
