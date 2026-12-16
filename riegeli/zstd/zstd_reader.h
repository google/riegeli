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

#ifndef RIEGELI_ZSTD_ZSTD_READER_H_
#define RIEGELI_ZSTD_ZSTD_READER_H_

#include <stddef.h>
#include <stdint.h>

#include <limits>
#include <memory>
#include <optional>
#include <utility>

#include "absl/base/attributes.h"
#include "absl/base/optimization.h"
#include "absl/log/absl_check.h"
#include "absl/status/status.h"
#include "riegeli/base/dependency.h"
#include "riegeli/base/initializer.h"
#include "riegeli/base/object.h"
#include "riegeli/base/recycling_pool.h"
#include "riegeli/bytes/buffer_options.h"
#include "riegeli/bytes/buffered_reader.h"
#include "riegeli/bytes/reader.h"
#include "riegeli/bytes/types.h"
#include "riegeli/zstd/zstd_dictionary.h"  // IWYU pragma: export
#include "zstd.h"

namespace riegeli {

// Template parameter independent part of `ZstdReader`.
class ZstdReaderBase : public BufferedReader {
 public:
  class Options : public BufferOptionsBase<Options> {
   public:
    Options() noexcept {}

    Options(const Options& that) = default;
    Options& operator=(const Options& that) = default;

    Options(Options&& that) = default;
    Options& operator=(Options&& that) = default;

    // If `true`, supports decompressing as much as possible from a truncated
    // source, then retrying when the source has grown. This has a small
    // performance penalty.
    //
    // Default: `false`.
    Options& set_growing_source(bool growing_source) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      growing_source_ = growing_source;
      return *this;
    }
    Options&& set_growing_source(bool growing_source) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_growing_source(growing_source));
    }
    bool growing_source() const { return growing_source_; }

    // If `true`, concatenated compressed frames are decoded to concatenation
    // of their decompressed contents. An empty compressed stream is decoded to
    // empty decompressed contents.
    //
    // If `false`, exactly one compressed frame is consumed.
    //
    // Default: `false`.
    Options& set_concatenate(bool concatenate) & ABSL_ATTRIBUTE_LIFETIME_BOUND {
      concatenate_ = concatenate;
      return *this;
    }
    Options&& set_concatenate(bool concatenate) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_concatenate(concatenate));
    }
    bool concatenate() const { return concatenate_; }

    // Maximum acceptable logarithm of the LZ77 sliding window size.
    //
    // Bounds memory usage of decompression. Frames declaring a window size
    // larger than `uint64_t{1} << max_window_log` are rejected regardless of
    // input chunking or whether streaming or single-pass decompression is used.
    //
    // `max_window_log` must be between `kMinWindowLog` (10) and `kMaxWindowLog`
    // (30 in 32-bit build, 31 in 64-bit build). Default: `kMaxWindowLog`.
    static constexpr int kMinWindowLog = 10;  // `ZSTD_WINDOWLOG_MIN`
    static constexpr int kMaxWindowLog =
        sizeof(size_t) == 4 ? 30 : 31;  // `ZSTD_WINDOWLOG_MAX`
    Options& set_max_window_log(int max_window_log) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      ABSL_DCHECK_GE(max_window_log, kMinWindowLog)
          << "Failed precondition of "
             "ZstdReaderBase::Options::set_max_window_log(): "
             "max window log out of range";
      ABSL_DCHECK_LE(max_window_log, kMaxWindowLog)
          << "Failed precondition of "
             "ZstdReaderBase::Options::set_max_window_log(): "
             "max window log out of range";
      max_window_log_ = max_window_log;
      return *this;
    }
    Options&& set_max_window_log(int max_window_log) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_max_window_log(max_window_log));
    }
    int max_window_log() const { return max_window_log_; }

    // If `true`, skips verifying the frame content checksum (XXH64) even when
    // the compressed stream contains one. This avoids redundant checksum
    // computation when data integrity is already verified by an outer layer.
    //
    // Default: `false`.
    Options& set_ignore_checksum(bool ignore_checksum) &
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      ignore_checksum_ = ignore_checksum;
      return *this;
    }
    Options&& set_ignore_checksum(bool ignore_checksum) &&
        ABSL_ATTRIBUTE_LIFETIME_BOUND {
      return std::move(set_ignore_checksum(ignore_checksum));
    }
    bool ignore_checksum() const { return ignore_checksum_; }

    // Zstd dictionary. The same dictionary must have been used for compression,
    // except that it is allowed to supply a dictionary for decompression even
    // if no dictionary was used for compression.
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

    // Options for a global `RecyclingPool` of decompression contexts.
    //
    // They tune the amount of memory which is kept to speed up creation of new
    // decompression sessions, and usage of a background thread to clean it.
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
    bool growing_source_ = false;
    bool concatenate_ = false;
    int max_window_log_ = kMaxWindowLog;
    bool ignore_checksum_ = false;
    ZstdDictionary dictionary_;
    RecyclingPoolOptions recycling_pool_options_;
  };

  // Returns the compressed `Reader`. Unchanged by `Close()`.
  virtual Reader* SrcReader() const ABSL_ATTRIBUTE_LIFETIME_BOUND = 0;

  // Returns `true` if the source is truncated (without a clean end of the
  // compressed stream) at the current position. In such case, if the source
  // does not grow, `Close()` will fail.
  //
  // Precondition: `Options::concatenate()` was `false`.
  bool truncated() const {
    ABSL_DCHECK(!concatenate_)
        << "Failed precondition of ZstdReaderBase::truncated(): "
           "Options::concatenate() is true";
    return truncated_ && available() == 0;
  }

  bool ToleratesReadingAhead() override;
  bool SupportsRewind() override;
  bool SupportsNewReader() override;

 protected:
  explicit ZstdReaderBase(Closed) noexcept : BufferedReader(kClosed) {}

  explicit ZstdReaderBase(BufferOptions buffer_options, bool growing_source,
                          bool concatenate, int max_window_log,
                          bool ignore_checksum, ZstdDictionary dictionary,
                          RecyclingPoolOptions recycling_pool_options);

  ZstdReaderBase(ZstdReaderBase&& that) noexcept;
  ZstdReaderBase& operator=(ZstdReaderBase&& that) noexcept;

  void Reset(Closed);
  void Reset(BufferOptions buffer_options, bool growing_source,
             bool concatenate, int max_window_log, bool ignore_checksum,
             ZstdDictionary dictionary,
             RecyclingPoolOptions recycling_pool_options);
  void Initialize(Reader* src);
  ABSL_ATTRIBUTE_COLD absl::Status AnnotateOverSrc(absl::Status status);

  void Done() override;
  ABSL_ATTRIBUTE_COLD absl::Status AnnotateStatusImpl(
      absl::Status status) override;
  bool ReadInternal(size_t min_length, size_t max_length, char* dest) override;
  void ExactSizeReached() override;
  bool SeekBehindBuffer(Position new_pos) override;
  std::unique_ptr<Reader> NewReaderImpl(Position initial_pos) override;

 private:
  struct ZSTD_DCtxDeleter {
    void operator()(ZSTD_DCtx* ptr) const { ZSTD_freeDCtx(ptr); }
  };

  struct ZSTD_DCtxShouldRecycle {
    bool operator()(const ZSTD_DCtx* ptr) const {
      // Return streaming decompression contexts up to `windowLog == 21`
      // (~2.5 MiB) to `RecyclingPool`, while evicting larger `windowLog >= 22`
      // (> 4 MiB) workspaces.
      return ZSTD_sizeof_DCtx(ptr) <= (size_t{4} << 20);
    }
  };

  using ZSTD_DCtxPool =
      RecyclingPool<ZSTD_DCtx, ZSTD_DCtxDeleter, ZSTD_DCtxShouldRecycle>;

  static constexpr Position kMaxPosition = std::numeric_limits<Position>::max();

  void InitializeDecompressor(Reader& src);
  bool CheckWindowSize(Reader& src);

  // If `true`, supports decompressing as much as possible from a truncated
  // source, then retrying when the source has grown.
  bool growing_source_ = false;
  bool concatenate_ = false;
  int max_window_log_ = Options::kMaxWindowLog;
  bool ignore_checksum_ = false;
  Position initial_compressed_pos_ = 0;
  // If `true`, the source is truncated (without a clean end of the compressed
  // stream) at the current position. If the source does not grow, `Close()`
  // will fail.
  bool truncated_ = false;
  // If `true`, decompression has not started yet, so calling
  // `ZSTD_DCtx_setParameter()` or `ZSTD_decompressDCtx()` is valid.
  bool just_initialized_ = false;
  // If `true`, the next frame's window size has not yet been checked against
  // `max_window_log_`.
  bool check_window_size_ = false;
  ZstdDictionary dictionary_;
  RecyclingPoolOptions recycling_pool_options_;
  // If `ok()` but `decompressor_ == nullptr` then all data have been
  // decompressed, `exact_size() == limit_pos()`, and `ReadInternal()` must not
  // be called again.
  ZSTD_DCtxPool::Handle decompressor_;
};

// A `Reader` which decompresses data with Zstd after getting it from another
// `Reader`.
//
// The `Src` template parameter specifies the type of the object providing and
// possibly owning the compressed `Reader`. `Src` must support
// `Dependency<Reader*, Src>`, e.g. `Reader*` (not owned, default),
// `ChainReader<>` (owned), `std::unique_ptr<Reader>` (owned),
// `Any<Reader*>` (maybe owned).
//
// By relying on CTAD the template argument can be deduced as `TargetT` of the
// type of the first constructor argument.
//
// The compressed `Reader` must not be accessed until the `ZstdReader` is closed
// or no longer used.
template <typename Src = Reader*>
class ZstdReader : public ZstdReaderBase {
 public:
  // Creates a closed `ZstdReader`.
  explicit ZstdReader(Closed) noexcept : ZstdReaderBase(kClosed) {}

  // Will read from the compressed `Reader` provided by `src`.
  explicit ZstdReader(Initializer<Src> src, Options options = Options());

  ZstdReader(ZstdReader&& that) = default;
  ZstdReader& operator=(ZstdReader&& that) = default;

  // Makes `*this` equivalent to a newly constructed `ZstdReader`. This avoids
  // constructing a temporary `ZstdReader` and moving from it.
  ABSL_ATTRIBUTE_REINITIALIZES void Reset(Closed);
  ABSL_ATTRIBUTE_REINITIALIZES void Reset(Initializer<Src> src,
                                          Options options = Options());

  // Returns the object providing and possibly owning the compressed `Reader`.
  // Unchanged by `Close()`.
  Src& src() ABSL_ATTRIBUTE_LIFETIME_BOUND { return src_.manager(); }
  const Src& src() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
    return src_.manager();
  }
  Reader* SrcReader() const ABSL_ATTRIBUTE_LIFETIME_BOUND override {
    return src_.get();
  }

 protected:
  void Done() override;
  void HintReadAllImpl() override;
  void VerifyEndImpl() override;

 private:
  // The object providing and possibly owning the compressed `Reader`.
  Dependency<Reader*, Src> src_;
};

explicit ZstdReader(Closed) -> ZstdReader<DeleteCtad<Closed>>;
template <typename Src>
explicit ZstdReader(Src&& src,
                    ZstdReaderBase::Options options = ZstdReaderBase::Options())
    -> ZstdReader<TargetT<Src>>;

// Returns `true` if the data look like they have been Zstd-compressed.
//
// The current position of `src` is unchanged.
bool RecognizeZstd(Reader& src);

// Returns the claimed uncompressed size of Zstd-compressed data.
//
// If the data consists of multiple frames, only the first frame is considered.
//
// Returns `std::nullopt` if the size was not stored or on failure. The size is
// stored if `Writer::PledgeWriteLength()` was called before compression began.
//
// The current position of `src` is unchanged.
std::optional<Position> ZstdUncompressedSize(Reader& src);

// Returns the dictionary ID needed to read `src`, or 0 if none is needed.
//
// Returns `std::nullopt` on failure.
//
// The current position of `src` is unchanged.
std::optional<uint32_t> ZstdDictId(Reader& src);

// Implementation details follow.

inline ZstdReaderBase::ZstdReaderBase(
    BufferOptions buffer_options, bool growing_source, bool concatenate,
    int max_window_log, bool ignore_checksum, ZstdDictionary dictionary,
    RecyclingPoolOptions recycling_pool_options)
    : BufferedReader(buffer_options),
      growing_source_(growing_source),
      concatenate_(concatenate),
      max_window_log_(max_window_log),
      ignore_checksum_(ignore_checksum),
      dictionary_(std::move(dictionary)),
      recycling_pool_options_(recycling_pool_options) {}

inline ZstdReaderBase::ZstdReaderBase(ZstdReaderBase&& that) noexcept
    : BufferedReader(static_cast<BufferedReader&&>(that)),
      growing_source_(that.growing_source_),
      concatenate_(that.concatenate_),
      max_window_log_(that.max_window_log_),
      ignore_checksum_(that.ignore_checksum_),
      initial_compressed_pos_(that.initial_compressed_pos_),
      truncated_(that.truncated_),
      just_initialized_(that.just_initialized_),
      check_window_size_(that.check_window_size_),
      dictionary_(std::move(that.dictionary_)),
      recycling_pool_options_(that.recycling_pool_options_),
      decompressor_(std::move(that.decompressor_)) {}

inline ZstdReaderBase& ZstdReaderBase::operator=(
    ZstdReaderBase&& that) noexcept {
  BufferedReader::operator=(static_cast<BufferedReader&&>(that));
  growing_source_ = that.growing_source_;
  concatenate_ = that.concatenate_;
  max_window_log_ = that.max_window_log_;
  ignore_checksum_ = that.ignore_checksum_;
  initial_compressed_pos_ = that.initial_compressed_pos_;
  truncated_ = that.truncated_;
  just_initialized_ = that.just_initialized_;
  check_window_size_ = that.check_window_size_;
  dictionary_ = std::move(that.dictionary_);
  recycling_pool_options_ = that.recycling_pool_options_;
  decompressor_ = std::move(that.decompressor_);
  return *this;
}

inline void ZstdReaderBase::Reset(Closed) {
  BufferedReader::Reset(kClosed);
  growing_source_ = false;
  concatenate_ = false;
  max_window_log_ = Options::kMaxWindowLog;
  ignore_checksum_ = false;
  initial_compressed_pos_ = 0;
  truncated_ = false;
  just_initialized_ = false;
  check_window_size_ = false;
  recycling_pool_options_ = RecyclingPoolOptions();
  decompressor_.reset();
  dictionary_ = ZstdDictionary();
}

inline void ZstdReaderBase::Reset(BufferOptions buffer_options,
                                  bool growing_source, bool concatenate,
                                  int max_window_log, bool ignore_checksum,
                                  ZstdDictionary dictionary,
                                  RecyclingPoolOptions recycling_pool_options) {
  BufferedReader::Reset(buffer_options);
  growing_source_ = growing_source;
  concatenate_ = concatenate;
  max_window_log_ = max_window_log;
  ignore_checksum_ = ignore_checksum;
  initial_compressed_pos_ = 0;
  truncated_ = false;
  just_initialized_ = false;
  check_window_size_ = false;
  recycling_pool_options_ = recycling_pool_options;
  decompressor_.reset();
  dictionary_ = std::move(dictionary);
}

template <typename Src>
inline ZstdReader<Src>::ZstdReader(Initializer<Src> src, Options options)
    : ZstdReaderBase(options.buffer_options(), options.growing_source(),
                     options.concatenate(), options.max_window_log(),
                     options.ignore_checksum(), std::move(options.dictionary()),
                     options.recycling_pool_options()),
      src_(std::move(src)) {
  Initialize(src_.get());
}

template <typename Src>
inline void ZstdReader<Src>::Reset(Closed) {
  ZstdReaderBase::Reset(kClosed);
  src_.Reset();
}

template <typename Src>
inline void ZstdReader<Src>::Reset(Initializer<Src> src, Options options) {
  ZstdReaderBase::Reset(
      options.buffer_options(), options.growing_source(), options.concatenate(),
      options.max_window_log(), options.ignore_checksum(),
      std::move(options.dictionary()), options.recycling_pool_options());
  src_.Reset(std::move(src));
  Initialize(src_.get());
}

template <typename Src>
void ZstdReader<Src>::Done() {
  ZstdReaderBase::Done();
  if (src_.IsOwning()) {
    if (ABSL_PREDICT_FALSE(!src_->Close())) {
      FailWithoutAnnotation(AnnotateOverSrc(src_->status()));
    }
  }
}

template <typename Src>
void ZstdReader<Src>::HintReadAllImpl() {
  ZstdReaderBase::HintReadAllImpl();
  if (src_.IsOwning() && ABSL_PREDICT_TRUE(ok())) src_->HintReadAll();
}

template <typename Src>
void ZstdReader<Src>::VerifyEndImpl() {
  ZstdReaderBase::VerifyEndImpl();
  if (src_.IsOwning() && ABSL_PREDICT_TRUE(ok())) src_->VerifyEnd();
}

}  // namespace riegeli

#endif  // RIEGELI_ZSTD_ZSTD_READER_H_
