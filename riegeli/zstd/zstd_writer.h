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

#ifndef RIEGELI_ZSTD_ZSTD_WRITER_H_
#define RIEGELI_ZSTD_ZSTD_WRITER_H_

#include <stddef.h>

#include <limits>
#include <optional>
#include <utility>

#include "absl/base/attributes.h"
#include "absl/base/optimization.h"
#include "absl/log/absl_check.h"
#include "absl/status/status.h"
#include "absl/strings/string_view.h"
#include "riegeli/base/dependency.h"
#include "riegeli/base/initializer.h"
#include "riegeli/base/object.h"
#include "riegeli/base/recycling_pool.h"
#include "riegeli/bytes/buffer_options.h"
#include "riegeli/bytes/buffered_writer.h"
#include "riegeli/bytes/types.h"
#include "riegeli/bytes/writer.h"
#include "riegeli/zstd/zstd_dictionary.h"  // IWYU pragma: export
#include "zstd.h"

namespace riegeli {

class Reader;
template <typename Src>
class ZstdReader;

// Template parameter independent part of `ZstdWriter`.
class ZstdWriterBase : public BufferedWriter {
 public:
  class Options : public BufferOptionsBase<Options> {
   public:
    Options() noexcept {}

    Options(const Options& that) = default;
    Options& operator=(const Options& that) = default;

    Options(Options&& that) = default;
    Options& operator=(Options&& that) = default;

    // Tunes the tradeoff between compression density and compression speed
    // (higher = better density but slower).
    //
    // `compression_level` must be between `kMinCompressionLevel` (-131072)
    // and `kMaxCompressionLevel` (22). Level 0 is equivalent to
    // `ZSTD_CLEVEL_DEFAULT` which is normally 3.
    // Default: `kDefaultCompressionLevel` (`ZSTD_CLEVEL_DEFAULT`, normally 3).
    static constexpr int kMinCompressionLevel =
        -(1 << 17);                                  // `ZSTD_minCLevel()`
    static constexpr int kMaxCompressionLevel = 22;  // `ZSTD_maxCLevel()`
    static constexpr int kDefaultCompressionLevel = ZSTD_CLEVEL_DEFAULT;
    Options& set_compression_level(int compression_level) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      ABSL_DCHECK_GE(compression_level, kMinCompressionLevel)
          << "Failed precondition of "
             "ZstdWriterBase::Options::set_compression_level(): "
             "compression level out of range";
      ABSL_DCHECK_LE(compression_level, kMaxCompressionLevel)
          << "Failed precondition of "
             "ZstdWriterBase::Options::set_compression_level(): "
             "compression level out of range";
      compression_level_ = compression_level;
      return *this;
    }
    Options&& set_compression_level(int compression_level) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_compression_level(compression_level));
    }
    int compression_level() const { return compression_level_; }

    // Logarithm of the LZ77 sliding window size. This tunes the tradeoff
    // between compression density and memory usage (higher = better density but
    // more memory).
    //
    // Special value `std::nullopt` means to derive `window_log` from
    // `compression_level` and `size_hint`.
    //
    // `window_log` must be `std::nullopt` or between `kMinWindowLog` (10) and
    // `kMaxWindowLog` (30 in 32-bit build, 31 in 64-bit build). Default:
    // `std::nullopt`.
    static constexpr int kMinWindowLog = 10;  // `ZSTD_WINDOWLOG_MIN`
    static constexpr int kMaxWindowLog =
        sizeof(size_t) == 4 ? 30 : 31;  // `ZSTD_WINDOWLOG_MAX`
    Options& set_window_log(std::optional<int> window_log) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      if (window_log != std::nullopt) {
        ABSL_DCHECK_GE(*window_log, kMinWindowLog)
            << "Failed precondition of "
               "ZstdWriterBase::Options::set_window_log(): "
               "window log out of range";
        ABSL_DCHECK_LE(*window_log, kMaxWindowLog)
            << "Failed precondition of "
               "ZstdWriterBase::Options::set_window_log(): "
               "window log out of range";
      }
      window_log_or_0_ = window_log.value_or(0);
      return *this;
    }
    Options&& set_window_log(std::optional<int> window_log) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_window_log(window_log));
    }
    std::optional<int> window_log() const {
      if (window_log_or_0_ == 0) return std::nullopt;
      return window_log_or_0_;
    }

    // Attempts to fit compressed block size into approximately
    // `target_cblock_size`. A lower value allows the decompressor to begin
    // decompression sooner, having less data available, at the cost of
    // reducing compression density.
    //
    // Special value `std::nullopt` means no target.
    //
    // `target_cblock_size` must be `std::nullopt` or between
    // `kMinTargetCBlockSize` (1340) and `kMaxTargetCBlockSize` (131072).
    // Default: `std::nullopt`.
    static constexpr int kMinTargetCBlockSize =
        1340;  // `ZSTD_TARGETCBLOCKSIZE_MIN`
    static constexpr int kMaxTargetCBlockSize =
        1 << 17;  // `ZSTD_TARGETCBLOCKSIZE_MAX`
    Options& set_target_cblock_size(std::optional<int> target_cblock_size) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      if (target_cblock_size != std::nullopt) {
        ABSL_DCHECK_GE(*target_cblock_size, kMinTargetCBlockSize)
            << "Failed precondition of "
               "ZstdWriterBase::Options::set_target_cblock_size(): "
               "target CBlock size out of range";
        ABSL_DCHECK_LE(*target_cblock_size, kMaxTargetCBlockSize)
            << "Failed precondition of "
               "ZstdWriterBase::Options::set_target_cblock_size(): "
               "target CBlock size out of range";
      }
      target_cblock_size_or_0_ = target_cblock_size.value_or(0);
      return *this;
    }
    Options&& set_target_cblock_size(std::optional<int> target_cblock_size) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_target_cblock_size(target_cblock_size));
    }
    std::optional<int> target_cblock_size() const {
      if (target_cblock_size_or_0_ == 0) return std::nullopt;
      return target_cblock_size_or_0_;
    }

    // Zstd dictionary. The same dictionary must be used for decompression.
    //
    // Default: `ZstdDictionary()`.
    Options& set_dictionary(ZstdDictionary dictionary) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      dictionary_ = std::move(dictionary);
      return *this;
    }
    Options&& set_dictionary(ZstdDictionary dictionary) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_dictionary(std::move(dictionary)));
    }
    ZstdDictionary& dictionary() ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return dictionary_;
    }
    const ZstdDictionary& dictionary() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return dictionary_;
    }

    // If `true`, computes checksum of uncompressed data and stores it in the
    // compressed stream. This lets decompression verify the checksum.
    //
    // Default: `false`.
    Options& set_store_checksum(bool store_checksum) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      store_checksum_ = store_checksum;
      return *this;
    }
    Options&& set_store_checksum(bool store_checksum) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_store_checksum(store_checksum));
    }
    bool store_checksum() const { return store_checksum_; }

    // Deprecated: use `Writer::PledgeWriteLength()` instead, or omit when
    // using `riegeli::Write()`, `riegeli::CopyAll()`, or
    // `riegeli::SerializeMessage()`.
    //
    // Exact uncompressed size, or `std::nullopt` if unknown. This may improve
    // compression density and performance, and causes the size to be stored in
    // the compressed stream header.
    //
    // If the pledged size turns out to not match reality, compression fails.
    //
    // Default: `std::nullopt`.
    ABSL_DEPRECATED(
        "Use Writer::PledgeWriteLength() instead, or omit when using "
        "riegeli::Write(), riegeli::CopyAll(), or riegeli::SerializeMessage().")
    Options& set_pledged_size(std::optional<Position> pledged_size) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      pledged_size_ = pledged_size;
      return *this;
    }
    ABSL_DEPRECATED(
        "Use Writer::PledgeWriteLength() instead, or omit when using "
        "riegeli::Write(), riegeli::CopyAll(), or riegeli::SerializeMessage().")
    Options&& set_pledged_size(std::optional<Position> pledged_size) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      pledged_size_ = pledged_size;
      return std::move(*this);
    }
    std::optional<Position> pledged_size() const { return pledged_size_; }

    // If `false`, `ZstdWriter` lets the destination choose buffer sizes.
    //
    // If `true`, `ZstdWriter` tries to compress all data in one step:
    //
    //  * Flattens uncompressed data if `Writer::PledgeWriteLength()` was
    //    called before writing.
    //
    //  * Asks the destination for a flat buffer with the maximum possible
    //    compressed size, as long as the uncompressed size is known before
    //    compression begins (e.g. via `Writer::PledgeWriteLength()` or when
    //    all data fits in the buffer before `Close()`).
    //
    // This enables one-shot compression, which is faster and avoids allocating
    // streaming output buffers in the compression context (which would remain
    // cached in the `RecyclingPool`), at the cost of higher memory usage in
    // the destination (and in the input buffer if flattened).
    //
    // Default: `false`.
    Options& set_reserve_max_size(bool reserve_max_size) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      reserve_max_size_ = reserve_max_size;
      return *this;
    }
    Options&& set_reserve_max_size(bool reserve_max_size) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_reserve_max_size(reserve_max_size));
    }
    bool reserve_max_size() const { return reserve_max_size_; }

    // Options for a global `RecyclingPool` of compression contexts.
    //
    // They tune the amount of memory which is kept to speed up creation of new
    // compression sessions, and usage of a background thread to clean it.
    //
    // Default: `RecyclingPoolOptions()`.
    Options& set_recycling_pool_options(
        RecyclingPoolOptions recycling_pool_options) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      recycling_pool_options_ = recycling_pool_options;
      return *this;
    }
    Options&& set_recycling_pool_options(
        RecyclingPoolOptions recycling_pool_options) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_recycling_pool_options(recycling_pool_options));
    }
    const RecyclingPoolOptions& recycling_pool_options() const
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return recycling_pool_options_;
    }

   private:
    int compression_level_ = kDefaultCompressionLevel;
    int window_log_or_0_ = 0;
    int target_cblock_size_or_0_ = 0;
    ZstdDictionary dictionary_;
    bool store_checksum_ = false;
    std::optional<Position> pledged_size_;
    bool reserve_max_size_ = false;
    RecyclingPoolOptions recycling_pool_options_;
  };

  // Returns the compressed `Writer`. Unchanged by `Close()`.
  virtual Writer* DestWriter() const ABSL_ATTRIBUTE_LIFETIME_BOUND = 0;

  bool SupportsReadMode() override;

 protected:
  explicit ZstdWriterBase(Closed) noexcept : BufferedWriter(kClosed) {}

  explicit ZstdWriterBase(BufferOptions buffer_options,
                          ZstdDictionary dictionary, bool reserve_max_size,
                          RecyclingPoolOptions recycling_pool_options);

  ZstdWriterBase(ZstdWriterBase&& that) noexcept;
  ZstdWriterBase& operator=(ZstdWriterBase&& that) noexcept;

  void Reset(Closed);
  void Reset(BufferOptions buffer_options, ZstdDictionary dictionary,
             bool reserve_max_size,
             RecyclingPoolOptions recycling_pool_options);
  void Initialize(Writer* dest, int compression_level, int window_log_or_0,
                  int target_cblock_size_or_0, bool store_checksum,
                  std::optional<Position> pledged_size);
  ABSL_ATTRIBUTE_COLD absl::Status AnnotateOverDest(absl::Status status);

  void DoneBehindBuffer(absl::string_view src) override;
  void Done() override;
  ABSL_ATTRIBUTE_COLD absl::Status AnnotateStatusImpl(
      absl::Status status) override;
  void PledgeWriteLengthImpl(Position pledged_length) override;
  void HintWriteLengthImpl(Position hinted_length) override;
  bool WriteInternal(absl::string_view src) override;
  bool FlushBehindBuffer(absl::string_view src, FlushType flush_type) override;
  Reader* ReadModeBehindBuffer(Position initial_pos) override;

 private:
  struct ZSTD_CCtxDeleter {
    void operator()(ZSTD_CCtx* ptr) const { ZSTD_freeCCtx(ptr); }
  };

  struct ZSTD_CCtxShouldRecycle {
    bool operator()(const ZSTD_CCtx* ptr) const {
      // Return unpledged compression contexts up to level 8 (`windowLog <= 21`,
      // ~7.7 MiB) and pledged small-block streams to `RecyclingPool`, while
      // evicting larger (> 8 MiB) workspaces.
      return ZSTD_sizeof_CCtx(ptr) <= (size_t{8} << 20);
    }
  };

  using ZSTD_CCtxPool =
      RecyclingPool<ZSTD_CCtx, ZSTD_CCtxDeleter, ZSTD_CCtxShouldRecycle>;

  static constexpr Position kMaxPosition = std::numeric_limits<Position>::max();

  bool WriteInternal(absl::string_view src, Writer& dest,
                     ZSTD_EndDirective end_op);

  ZstdDictionary dictionary_;
  ZstdDictionary::ZSTD_CDictHandle compression_dictionary_;
  std::optional<Position> pledged_size_;
  bool reserve_max_size_ = false;
  // If `true`, compression has not started yet, so calling
  // `ZSTD_CCtx_setParameter()`, `ZSTD_CCtx_setPledgedSrcSize()`, or
  // `ZSTD_compress2()` is valid.
  bool just_initialized_ = false;
  Position initial_compressed_pos_ = 0;
  RecyclingPoolOptions recycling_pool_options_;
  // If `ok()` but `compressor_ == nullptr` then `*pledged_size_` has been
  // reached. In this case `ZSTD_compressStream2()` must not be called again.
  ZSTD_CCtxPool::Handle compressor_;

  AssociatedReader<ZstdReader<Reader*>> associated_reader_;
};

// A `Writer` which compresses data with Zstd before passing it to another
// `Writer`.
//
// The `Dest` template parameter specifies the type of the object providing and
// possibly owning the compressed `Writer`. `Dest` must support
// `Dependency<Writer*, Dest>`, e.g. `Writer*` (not owned, default),
// `ChainWriter<>` (owned), `std::unique_ptr<Writer>` (owned),
// `Any<Writer*>` (maybe owned).
//
// By relying on CTAD the template argument can be deduced as `TargetT` of the
// type of the first constructor argument.
//
// The compressed `Writer` must not be accessed until the `ZstdWriter` is closed
// or no longer used, except that it is allowed to read the destination of the
// compressed `Writer` immediately after `Flush()`.
template <typename Dest = Writer*>
class ZstdWriter : public ZstdWriterBase {
 public:
  // Creates a closed `ZstdWriter`.
  explicit ZstdWriter(Closed) noexcept : ZstdWriterBase(kClosed) {}

  // Will write to the compressed `Writer` provided by `dest`.
  explicit ZstdWriter(Initializer<Dest> dest, Options options = Options());

  ZstdWriter(ZstdWriter&& that) = default;
  ZstdWriter& operator=(ZstdWriter&& that) = default;

  // Makes `*this` equivalent to a newly constructed `ZstdWriter`. This avoids
  // constructing a temporary `ZstdWriter` and moving from it.
  ABSL_ATTRIBUTE_REINITIALIZES void Reset(Closed);
  ABSL_ATTRIBUTE_REINITIALIZES void Reset(Initializer<Dest> dest,
                                          Options options = Options());

  // Returns the object providing and possibly owning the compressed `Writer`.
  // Unchanged by `Close()`.
  Dest& dest() ABSL_ATTRIBUTE_LIFETIME_BOUND { return dest_.manager(); }
  const Dest& dest() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
    return dest_.manager();
  }
  Writer* DestWriter() const ABSL_ATTRIBUTE_LIFETIME_BOUND override {
    return dest_.get();
  }

 protected:
  void Done() override;
  bool FlushImpl(FlushType flush_type) override;

 private:
  // The object providing and possibly owning the compressed `Writer`.
  Dependency<Writer*, Dest> dest_;
};

explicit ZstdWriter(Closed) -> ZstdWriter<DeleteCtad<Closed>>;
template <typename Dest>
explicit ZstdWriter(Dest&& dest,
                    ZstdWriterBase::Options options = ZstdWriterBase::Options())
    -> ZstdWriter<TargetT<Dest>>;

// Implementation details follow.

inline ZstdWriterBase::ZstdWriterBase(
    BufferOptions buffer_options, ZstdDictionary dictionary,
    bool reserve_max_size, RecyclingPoolOptions recycling_pool_options)
    : BufferedWriter(buffer_options),
      dictionary_(std::move(dictionary)),
      reserve_max_size_(reserve_max_size),
      recycling_pool_options_(recycling_pool_options) {}

inline ZstdWriterBase::ZstdWriterBase(ZstdWriterBase&& that) noexcept
    : BufferedWriter(static_cast<BufferedWriter&&>(that)),
      dictionary_(std::move(that.dictionary_)),
      compression_dictionary_(std::move(that.compression_dictionary_)),
      pledged_size_(that.pledged_size_),
      reserve_max_size_(that.reserve_max_size_),
      just_initialized_(that.just_initialized_),
      initial_compressed_pos_(that.initial_compressed_pos_),
      recycling_pool_options_(that.recycling_pool_options_),
      compressor_(std::move(that.compressor_)),
      associated_reader_(std::move(that.associated_reader_)) {}

inline ZstdWriterBase& ZstdWriterBase::operator=(
    ZstdWriterBase&& that) noexcept {
  BufferedWriter::operator=(static_cast<BufferedWriter&&>(that));
  // Must be destroyed before `compression_dictionary_` and `dictionary_`.
  compressor_ = std::move(that.compressor_);
  compression_dictionary_ = std::move(that.compression_dictionary_);
  dictionary_ = std::move(that.dictionary_);
  pledged_size_ = that.pledged_size_;
  reserve_max_size_ = that.reserve_max_size_;
  just_initialized_ = that.just_initialized_;
  initial_compressed_pos_ = that.initial_compressed_pos_;
  recycling_pool_options_ = that.recycling_pool_options_;
  associated_reader_ = std::move(that.associated_reader_);
  return *this;
}

inline void ZstdWriterBase::Reset(Closed) {
  BufferedWriter::Reset(kClosed);
  pledged_size_ = std::nullopt;
  reserve_max_size_ = false;
  just_initialized_ = false;
  initial_compressed_pos_ = 0;
  recycling_pool_options_ = RecyclingPoolOptions();
  compressor_.reset();
  // Must be destroyed after `compressor_`.
  compression_dictionary_.reset();
  // Must be destroyed after `compression_dictionary_`.
  dictionary_ = ZstdDictionary();
  associated_reader_.Reset();
}

inline void ZstdWriterBase::Reset(BufferOptions buffer_options,
                                  ZstdDictionary dictionary,
                                  bool reserve_max_size,
                                  RecyclingPoolOptions recycling_pool_options) {
  BufferedWriter::Reset(buffer_options);
  pledged_size_ = std::nullopt;
  reserve_max_size_ = reserve_max_size;
  just_initialized_ = false;
  initial_compressed_pos_ = 0;
  recycling_pool_options_ = recycling_pool_options;
  compressor_.reset();
  // Must be destroyed after `compressor_`.
  compression_dictionary_.reset();
  // Must be destroyed after `compression_dictionary_`.
  dictionary_ = std::move(dictionary);
  associated_reader_.Reset();
}

template <typename Dest>
inline ZstdWriter<Dest>::ZstdWriter(Initializer<Dest> dest, Options options)
    : ZstdWriterBase(options.buffer_options(), std::move(options.dictionary()),
                     options.reserve_max_size(),
                     options.recycling_pool_options()),
      dest_(std::move(dest)) {
  Initialize(dest_.get(), options.compression_level(),
             options.window_log().value_or(0),
             options.target_cblock_size().value_or(0), options.store_checksum(),
             options.pledged_size());
}

template <typename Dest>
inline void ZstdWriter<Dest>::Reset(Closed) {
  ZstdWriterBase::Reset(kClosed);
  dest_.Reset();
}

template <typename Dest>
inline void ZstdWriter<Dest>::Reset(Initializer<Dest> dest, Options options) {
  ZstdWriterBase::Reset(
      options.buffer_options(), std::move(options.dictionary()),
      options.reserve_max_size(), options.recycling_pool_options());
  dest_.Reset(std::move(dest));
  Initialize(dest_.get(), options.compression_level(),
             options.window_log().value_or(0),
             options.target_cblock_size().value_or(0), options.store_checksum(),
             options.pledged_size());
}

template <typename Dest>
void ZstdWriter<Dest>::Done() {
  ZstdWriterBase::Done();
  if (dest_.IsOwning()) {
    if (ABSL_PREDICT_FALSE(!dest_->Close())) {
      FailWithoutAnnotation(AnnotateOverDest(dest_->status()));
    }
  }
}

template <typename Dest>
bool ZstdWriter<Dest>::FlushImpl(FlushType flush_type) {
  if (ABSL_PREDICT_FALSE(!ZstdWriterBase::FlushImpl(flush_type))) return false;
  if (flush_type != FlushType::kFromObject || dest_.IsOwning()) {
    if (ABSL_PREDICT_FALSE(!dest_->Flush(flush_type))) {
      return FailWithoutAnnotation(AnnotateOverDest(dest_->status()));
    }
  }
  return true;
}

}  // namespace riegeli

#endif  // RIEGELI_ZSTD_ZSTD_WRITER_H_
