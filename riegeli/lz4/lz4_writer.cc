// Copyright 2022 Google LLC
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

// Enables the experimental lz4 API (stable since lz4 1.10):
//  * `LZ4F_compressFrame_usingCDict()`
//  * `LZ4F_compressBegin_usingCDict()`
#define LZ4F_STATIC_LINKING_ONLY

#include "riegeli/lz4/lz4_writer.h"

#include <stddef.h>

#include <memory>
#include <optional>
#include <utility>

#include "absl/base/optimization.h"
#include "absl/log/absl_check.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "lz4frame.h"
#include "riegeli/base/arithmetic.h"
#include "riegeli/base/recycling_pool.h"
#include "riegeli/base/status.h"
#include "riegeli/bytes/buffered_writer.h"
#include "riegeli/bytes/reader.h"
#include "riegeli/bytes/types.h"
#include "riegeli/bytes/writer.h"
#include "riegeli/lz4/lz4_reader.h"

namespace riegeli {

namespace {

// Shrinks `block_size_id` to the smallest LZ4 block size that fits `size`
// (never growing it). Returns `true` when `size` fits in a single block.
inline bool ShrinkBlockSize(Position size, LZ4F_blockSizeID_t& block_size_id) {
  if (size <= Position{64} << 10) {
    block_size_id = LZ4F_max64KB;
    return true;
  }
  if (size <= Position{256} << 10 && block_size_id >= LZ4F_max256KB) {
    block_size_id = LZ4F_max256KB;
    return true;
  }
  if (size <= Position{1} << 20 && block_size_id >= LZ4F_max1MB) {
    block_size_id = LZ4F_max1MB;
    return true;
  }
  return size <= Position{4} << 20 && block_size_id >= LZ4F_max4MB;
}

}  // namespace

void Lz4WriterBase::Initialize(Writer* dest, int compression_level,
                               int window_log, bool store_content_checksum,
                               bool store_block_checksum,
                               std::optional<Position> pledged_size) {
  ABSL_DCHECK(dest != nullptr)
      << "Failed precondition of Lz4Writer: null Writer pointer";
  if (ABSL_PREDICT_FALSE(!dest->ok())) {
    FailWithoutAnnotation(AnnotateOverDest(dest->status()));
    return;
  }
  initial_compressed_pos_ = dest->pos();

  if (!dictionary_.empty()) {
    compression_dictionary_ = dictionary_.PrepareCompressionDictionary();
    if (ABSL_PREDICT_FALSE(compression_dictionary_ == nullptr)) {
      Fail(absl::InternalError("LZ4F_createCDict() failed"));
      return;
    }
  }

  {
    LZ4F_errorCode_t result = 0;
    compressor_ =
        RecyclingPool<LZ4F_cctx, LZ4F_cctxDeleter>::global(
            recycling_pool_options_)
            .Get([&result] {
              LZ4F_cctx* compressor = nullptr;
              result = LZ4F_createCompressionContext(&compressor, LZ4F_VERSION);
              return std::unique_ptr<LZ4F_cctx, LZ4F_cctxDeleter>(compressor);
            });
    if (ABSL_PREDICT_FALSE(LZ4F_isError(result))) {
      Fail(absl::InternalError(
          absl::StrCat("LZ4F_createCompressionContext() failed: ",
                       LZ4F_getErrorName(result))));
      return;
    }
  }

  preferences_.compressionLevel = compression_level;
  preferences_.frameInfo.blockSizeID = window_log < 18   ? LZ4F_max64KB
                                       : window_log < 20 ? LZ4F_max256KB
                                       : window_log < 22 ? LZ4F_max1MB
                                                         : LZ4F_max4MB;
  preferences_.frameInfo.blockMode = LZ4F_blockLinked;
  preferences_.frameInfo.contentChecksumFlag = store_content_checksum
                                                   ? LZ4F_contentChecksumEnabled
                                                   : LZ4F_noContentChecksum;
  preferences_.frameInfo.contentSize = 0;
  preferences_.frameInfo.dictID = dictionary_.dict_id();
  preferences_.frameInfo.blockChecksumFlag =
      store_block_checksum ? LZ4F_blockChecksumEnabled : LZ4F_noBlockChecksum;
  preferences_.autoFlush = 0;

  just_initialized_ = true;
  if (pledged_size != std::nullopt) PledgeWriteLengthImpl(*pledged_size);
}

inline bool Lz4WriterBase::BeginCompression(Writer& dest) {
  ABSL_DCHECK(just_initialized_)
      << "Failed precondition of Lz4WriterBase::BeginCompression(): "
         "compression already started";
  just_initialized_ = false;
  if (pledged_size_ != std::nullopt && preferences_.autoFlush == 0) {
    // Shrink `blockSizeID` for multi-write pledged-size streams to reduce
    // `LZ4F_cctx` `tmpBuff` and `LZ4F_compressBound()` sizes. Keep
    // `LZ4F_blockLinked` because mid-stream `Flush()` may emit multiple blocks.
    ShrinkBlockSize(*pledged_size_, preferences_.frameInfo.blockSizeID);
  }
  if (ABSL_PREDICT_FALSE(!dest.Push(LZ4F_HEADER_SIZE_MAX))) {
    return FailWithoutAnnotation(AnnotateOverDest(dest.status()));
  }
  const size_t result = LZ4F_compressBegin_usingCDict(
      compressor_.get(), dest.cursor(), dest.available(),
      compression_dictionary_, &preferences_);
  if (ABSL_PREDICT_FALSE(LZ4F_isError(result))) {
    return Fail(absl::InternalError(
        absl::StrCat("LZ4F_compressBegin_usingCDict() failed: ",
                     LZ4F_getErrorName(result))));
  }
  dest.move_cursor(result);
  return true;
}

void Lz4WriterBase::DoneBehindBuffer(absl::string_view src) {
  ABSL_DCHECK_EQ(start_to_limit(), 0u)
      << "Failed precondition of BufferedWriter::DoneBehindBuffer(): "
         "buffer not empty";
  if (ABSL_PREDICT_FALSE(!ok())) return;
  Writer& dest = *DestWriter();
  WriteInternal(src, dest, EndOp::kEnd);
}

void Lz4WriterBase::Done() {
  BufferedWriter::Done();
  compressor_.reset();
  compression_dictionary_ = nullptr;
  // Must be destroyed after `compressor_`.
  dictionary_ = Lz4Dictionary();
  just_initialized_ = false;
  associated_reader_.Reset();
}

inline bool Lz4WriterBase::DoneCompression(Writer& dest) {
  LZ4F_preferences_t preferences = preferences_;
  // When nothing is buffered in `LZ4F_cctx`, `LZ4F_compressEnd()` writes only
  // the frame footer, so `autoFlush = 1` tightens `LZ4F_compressBound(0)` from
  // a full block size to a few bytes.
  if (buffered_length_ == 0) preferences.autoFlush = 1;
  if (ABSL_PREDICT_FALSE(!dest.Push(LZ4F_compressBound(0, &preferences)))) {
    return FailWithoutAnnotation(AnnotateOverDest(dest.status()));
  }
  const size_t result = LZ4F_compressEnd(compressor_.get(), dest.cursor(),
                                         dest.available(), nullptr);
  if (ABSL_PREDICT_FALSE(LZ4F_isError(result))) {
    return Fail(absl::InternalError(absl::StrCat("LZ4F_compressEnd() failed: ",
                                                 LZ4F_getErrorName(result))));
  }
  dest.move_cursor(result);
  return true;
}

absl::Status Lz4WriterBase::AnnotateStatusImpl(absl::Status status) {
  if (is_open()) {
    Writer& dest = *DestWriter();
    status = dest.AnnotateStatus(std::move(status));
  }
  // The status might have been annotated by `dest` with the compressed
  // position. Clarify that the current position is the uncompressed position
  // instead of delegating to `BufferedWriter::AnnotateStatusImpl()`.
  return AnnotateOverDest(std::move(status));
}

absl::Status Lz4WriterBase::AnnotateOverDest(absl::Status status) {
  if (is_open()) {
    return Annotate(status, absl::StrCat("at uncompressed byte ", pos()));
  }
  return status;
}

void Lz4WriterBase::PledgeWriteLengthImpl(Position pledged_length) {
  if (ABSL_PREDICT_FALSE(!ok())) return;
  if (ABSL_PREDICT_FALSE(pledged_length > kMaxPosition - pos())) {
    FailOverflow();
    return;
  }
  const Position end_pos = pos() + pledged_length;
  if (pledged_size_ != std::nullopt) {
    if (ABSL_PREDICT_FALSE(end_pos != *pledged_size_)) {
      Fail(absl::FailedPreconditionError(absl::StrCat(
          "Conflicting pledged sizes: ", end_pos, " != ", *pledged_size_)));
    }
    return;
  }
  pledged_size_ = end_pos;
  if (reserve_max_size_ && start_pos() == 0 && start_to_limit() == 0) {
    set_buffer_options(buffer_options().set_buffer_size(
        UnsignedMax(SaturatingIntCast<size_t>(end_pos), size_t{1})));
  }
  BufferedWriter::HintWriteLengthImpl(pledged_length);
  if (just_initialized_) {
    preferences_.frameInfo.contentSize = IntCast<unsigned long long>(end_pos);
  }
}

void Lz4WriterBase::HintWriteLengthImpl(Position hinted_length) {
  if (pledged_size_ != std::nullopt) return;
  BufferedWriter::HintWriteLengthImpl(hinted_length);
}

bool Lz4WriterBase::WriteInternal(absl::string_view src) {
  ABSL_DCHECK(!src.empty())
      << "Failed precondition of BufferedWriter::WriteInternal(): "
         "nothing to write";
  ABSL_DCHECK(ok())
      << "Failed precondition of BufferedWriter::WriteInternal(): " << status();
  Writer& dest = *DestWriter();
  return WriteInternal(src, dest, EndOp::kContinue);
}

inline bool Lz4WriterBase::WriteInternal(absl::string_view src, Writer& dest,
                                         EndOp end_op) {
  ABSL_DCHECK(ok()) << "Failed precondition of Lz4WriterBase::WriteInternal(): "
                    << status();
  if (ABSL_PREDICT_FALSE(src.size() > kMaxPosition - start_pos())) {
    return FailOverflow();
  }
  if (pledged_size_ != std::nullopt) {
    const Position next_pos = start_pos() + src.size();
    if (compressor_ == nullptr) {
      if (ABSL_PREDICT_FALSE(!src.empty())) {
        return Fail(absl::FailedPreconditionError(
            absl::StrCat("Actual size does not match pledged size: ", next_pos,
                         " > ", *pledged_size_)));
      }
      return true;
    }
    if (next_pos >= *pledged_size_) {
      // Notify `compressor_` that this is the last fragment. This enables
      // optimizations (compressing directly to a long enough output buffer).
      end_op = EndOp::kEnd;
    }
    if (end_op == EndOp::kEnd) {
      if (ABSL_PREDICT_FALSE(next_pos != *pledged_size_)) {
        return Fail(absl::FailedPreconditionError(absl::StrCat(
            "Actual size does not match pledged size: ", next_pos,
            next_pos > *pledged_size_ ? " > " : " < ", *pledged_size_)));
      }
    }
  }
  if (just_initialized_ && end_op == EndOp::kEnd) {
    const size_t max_compressed_size =
        LZ4F_compressFrameBound(src.size(), &preferences_);
    if (reserve_max_size_) {
      // Ensure that the output buffer is actually long enough.
      if (ABSL_PREDICT_FALSE(!dest.Push(max_compressed_size))) {
        return FailWithoutAnnotation(AnnotateOverDest(dest.status()));
      }
    }
    if (dest.available() >= max_compressed_size) {
      // One-shot compression, avoiding the overhead of streaming.
      just_initialized_ = false;
      const size_t result = LZ4F_compressFrame_usingCDict(
          compressor_.get(), dest.cursor(), dest.available(), src.data(),
          src.size(), compression_dictionary_, &preferences_);
      if (ABSL_PREDICT_FALSE(LZ4F_isError(result))) {
        return Fail(absl::InternalError(
            absl::StrCat("LZ4F_compressFrame_usingCDict() failed: ",
                         LZ4F_getErrorName(result))));
      }
      dest.move_cursor(result);
      move_start_pos(src.size());
      compressor_.reset();
      return true;
    }
    // All data is provided in this single call. Enabling `autoFlush` avoids
    // buffering partial blocks in `LZ4F_cctx` and tightens
    // `LZ4F_compressBound()`. When data fits in one block, independent block
    // mode also avoids allocating `tmpBuff` in `LZ4F_cctx`.
    preferences_.autoFlush = 1;
    if (ShrinkBlockSize(src.size(), preferences_.frameInfo.blockSizeID)) {
      preferences_.frameInfo.blockMode = LZ4F_blockIndependent;
    }
  }
  if (just_initialized_) {
    if (ABSL_PREDICT_FALSE(!BeginCompression(dest))) return false;
  }
  if (!src.empty()) {
    size_t block_size;
    switch (preferences_.frameInfo.blockSizeID) {
      case LZ4F_max64KB:
        block_size = size_t{64} << 10;
        break;
      case LZ4F_max256KB:
        block_size = size_t{256} << 10;
        break;
      case LZ4F_max1MB:
        block_size = size_t{1} << 20;
        break;
      case LZ4F_max4MB:
        block_size = size_t{4} << 20;
        break;
      default:
        ABSL_UNREACHABLE();
    }
    LZ4F_compressOptions_t compress_options{};
    do {
      size_t src_length = src.size();
      // When `end_op == EndOp::kEnd`, `src` stays valid for the whole loop
      // until `DoneCompression()` ends the frame before `WriteInternal()`
      // returns.
      compress_options.stableSrc = end_op == EndOp::kEnd ? 1 : 0;
      if (!reserve_max_size_) {
        // Compressing the whole `src` in one step would require asking `dest`
        // for a potentially large flat buffer. To avoid this, split `src` into
        // smaller pieces.
        src_length = UnsignedMin(src_length, block_size - buffered_length_);
        // To reduce data copying, claim `compress_options.stableSrc` also when
        // this piece of `src` will not be needed after `WriteInternal()`
        // returns because at least a full block follows this piece.
        if (src.size() >= src_length + block_size) {
          compress_options.stableSrc = 1;
        }
      }
      if (ABSL_PREDICT_FALSE(
              !dest.Push(LZ4F_compressBound(src_length, &preferences_)))) {
        return FailWithoutAnnotation(AnnotateOverDest(dest.status()));
      }
      const size_t result = LZ4F_compressUpdate(
          compressor_.get(), dest.cursor(), dest.available(), src.data(),
          src_length, &compress_options);
      if (ABSL_PREDICT_FALSE(LZ4F_isError(result))) {
        return Fail(absl::InternalError(absl::StrCat(
            "LZ4F_compressUpdate() failed: ", LZ4F_getErrorName(result))));
      }
      dest.move_cursor(result);
      move_start_pos(src_length);
      src.remove_prefix(src_length);
      if (preferences_.autoFlush == 0) {
        buffered_length_ = (buffered_length_ + src_length) & (block_size - 1);
      }
    } while (!src.empty());
  }
  switch (end_op) {
    case EndOp::kContinue:
      return true;
    case EndOp::kFlush:
      // Skip `LZ4F_flush()` when nothing is buffered in `LZ4F_cctx` to avoid
      // pushing a full block size to `dest`.
      if (buffered_length_ > 0) {
        if (ABSL_PREDICT_FALSE(
                !dest.Push(LZ4F_compressBound(0, &preferences_)))) {
          return FailWithoutAnnotation(AnnotateOverDest(dest.status()));
        }
        const size_t result = LZ4F_flush(compressor_.get(), dest.cursor(),
                                         dest.available(), nullptr);
        ABSL_DCHECK(!LZ4F_isError(result))
            << "LZ4F_flush() failed: " << LZ4F_getErrorName(result);
        dest.move_cursor(result);
        buffered_length_ = 0;
      }
      return true;
    case EndOp::kEnd:
      if (ABSL_PREDICT_FALSE(!DoneCompression(dest))) return false;
      compressor_.reset();
      buffered_length_ = 0;
      return true;
  }
  ABSL_UNREACHABLE();
}

bool Lz4WriterBase::FlushBehindBuffer(absl::string_view src,
                                      FlushType flush_type) {
  ABSL_DCHECK_EQ(start_to_limit(), 0u)
      << "Failed precondition of BufferedWriter::FlushBehindBuffer(): "
         "buffer not empty";
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  Writer& dest = *DestWriter();
  return WriteInternal(src, dest, EndOp::kFlush);
}

bool Lz4WriterBase::SupportsReadMode() {
  Writer* const dest = DestWriter();
  return dest != nullptr && dest->SupportsReadMode();
}

Reader* Lz4WriterBase::ReadModeBehindBuffer(Position initial_pos) {
  ABSL_DCHECK_EQ(start_to_limit(), 0u)
      << "Failed precondition of BufferedWriter::ReadModeBehindBuffer(): "
         "buffer not empty";
  if (ABSL_PREDICT_FALSE(!Lz4WriterBase::FlushBehindBuffer(
          absl::string_view(), FlushType::kFromObject))) {
    return nullptr;
  }
  Writer& dest = *DestWriter();
  Reader* const compressed_reader = dest.ReadMode(initial_compressed_pos_);
  if (ABSL_PREDICT_FALSE(compressed_reader == nullptr)) {
    FailWithoutAnnotation(AnnotateOverDest(dest.status()));
    return nullptr;
  }
  Lz4Reader<>* const reader = associated_reader_.ResetReader(
      compressed_reader,
      Lz4ReaderBase::Options()
          .set_dictionary(dictionary_)
          .set_buffer_options(buffer_options())
          .set_recycling_pool_options(recycling_pool_options_));
  reader->Seek(initial_pos);
  return reader;
}

}  // namespace riegeli
