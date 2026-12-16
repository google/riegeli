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

// Enables the experimental zstd API:
//  * `ZSTD_WINDOWLOG_MIN`
//  * `ZSTD_WINDOWLOG_MAX`
//  * `ZSTD_TARGETCBLOCKSIZE_MIN`
//  * `ZSTD_TARGETCBLOCKSIZE_MAX`
//  * `ZSTD_c_srcSizeHint`
//  * `ZSTD_c_stableInBuffer`
#define ZSTD_STATIC_LINKING_ONLY

#include "riegeli/zstd/zstd_writer.h"

#include <stddef.h>

#include <memory>
#include <optional>
#include <utility>

#include "absl/base/optimization.h"
#include "absl/log/absl_check.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "riegeli/base/arithmetic.h"
#include "riegeli/base/recycling_pool.h"
#include "riegeli/base/status.h"
#include "riegeli/bytes/buffered_writer.h"
#include "riegeli/bytes/reader.h"
#include "riegeli/bytes/types.h"
#include "riegeli/bytes/writer.h"
#include "riegeli/zstd/zstd_reader.h"
#include "zstd.h"

namespace riegeli {

static_assert(ZstdWriterBase::Options::kMinWindowLog == ZSTD_WINDOWLOG_MIN);
static_assert(ZstdWriterBase::Options::kMaxWindowLog == ZSTD_WINDOWLOG_MAX);
// `ZSTD_TARGETCBLOCKSIZE_MIN` was 64 before zstd-1.5.6.
static_assert(ZstdWriterBase::Options::kMinTargetCBlockSize >=
              ZSTD_TARGETCBLOCKSIZE_MIN);
static_assert(ZstdWriterBase::Options::kMaxTargetCBlockSize ==
              ZSTD_TARGETCBLOCKSIZE_MAX);

void ZstdWriterBase::Initialize(Writer* dest, int compression_level,
                                int window_log_or_0,
                                int target_cblock_size_or_0,
                                bool store_checksum,
                                std::optional<Position> pledged_size) {
  ABSL_DCHECK(dest != nullptr)
      << "Failed precondition of ZstdWriter: null Writer pointer";
  if (ABSL_PREDICT_FALSE(!dest->ok())) {
    FailWithoutAnnotation(AnnotateOverDest(dest->status()));
    return;
  }
  initial_compressed_pos_ = dest->pos();
  compressor_ = ZSTD_CCtxPool::global(recycling_pool_options_)
                    .Get(
                        [] {
                          return std::unique_ptr<ZSTD_CCtx, ZSTD_CCtxDeleter>(
                              ZSTD_createCCtx());
                        },
                        [](ZSTD_CCtx* compressor) {
                          const size_t result = ZSTD_CCtx_reset(
                              compressor, ZSTD_reset_session_and_parameters);
                          ABSL_DCHECK(!ZSTD_isError(result))
                              << "ZSTD_CCtx_reset() failed: "
                              << ZSTD_getErrorName(result);
                        });
  if (ABSL_PREDICT_FALSE(compressor_ == nullptr)) {
    Fail(absl::InternalError("ZSTD_createCCtx() failed"));
    return;
  }
  {
    const size_t result = ZSTD_CCtx_setParameter(
        compressor_.get(), ZSTD_c_compressionLevel, compression_level);
    if (ABSL_PREDICT_FALSE(ZSTD_isError(result))) {
      Fail(absl::InternalError(absl::StrCat(
          "ZSTD_CCtx_setParameter(ZSTD_c_compressionLevel) failed: ",
          ZSTD_getErrorName(result))));
      return;
    }
  }
  if (window_log_or_0 != 0) {
    const size_t result = ZSTD_CCtx_setParameter(
        compressor_.get(), ZSTD_c_windowLog, window_log_or_0);
    if (ABSL_PREDICT_FALSE(ZSTD_isError(result))) {
      Fail(absl::InternalError(
          absl::StrCat("ZSTD_CCtx_setParameter(ZSTD_c_windowLog) failed: ",
                       ZSTD_getErrorName(result))));
      return;
    }
  }
  if (target_cblock_size_or_0 != 0) {
    const size_t result = ZSTD_CCtx_setParameter(
        compressor_.get(), ZSTD_c_targetCBlockSize, target_cblock_size_or_0);
    if (ABSL_PREDICT_FALSE(ZSTD_isError(result))) {
      Fail(absl::InternalError(absl::StrCat(
          "ZSTD_CCtx_setParameter(ZSTD_c_targetCBlockSize) failed: ",
          ZSTD_getErrorName(result))));
      return;
    }
  }
  {
    const size_t result = ZSTD_CCtx_setParameter(
        compressor_.get(), ZSTD_c_checksumFlag, store_checksum ? 1 : 0);
    if (ABSL_PREDICT_FALSE(ZSTD_isError(result))) {
      Fail(absl::InternalError(
          absl::StrCat("ZSTD_CCtx_setParameter(ZSTD_c_checksumFlag) failed: ",
                       ZSTD_getErrorName(result))));
      return;
    }
  }
  if (!dictionary_.empty()) {
    compression_dictionary_ =
        dictionary_.PrepareCompressionDictionary(compression_level);
    if (ABSL_PREDICT_FALSE(compression_dictionary_ == nullptr)) {
      Fail(absl::InternalError("ZSTD_createCDict_advanced() failed"));
      return;
    }
    const size_t result =
        ZSTD_CCtx_refCDict(compressor_.get(), compression_dictionary_.get());
    if (ABSL_PREDICT_FALSE(ZSTD_isError(result))) {
      Fail(absl::InternalError(absl::StrCat("ZSTD_CCtx_refCDict() failed: ",
                                            ZSTD_getErrorName(result))));
      return;
    }
  }
  just_initialized_ = true;
  if (pledged_size != std::nullopt) PledgeWriteLengthImpl(*pledged_size);
}

void ZstdWriterBase::DoneBehindBuffer(absl::string_view src) {
  ABSL_DCHECK_EQ(start_to_limit(), 0u)
      << "Failed precondition of BufferedWriter::DoneBehindBuffer(): "
         "buffer not empty";
  if (ABSL_PREDICT_FALSE(!ok())) return;
  Writer& dest = *DestWriter();
  WriteInternal(src, dest, ZSTD_e_end);
}

void ZstdWriterBase::Done() {
  BufferedWriter::Done();
  just_initialized_ = false;
  compressor_.reset();
  // Must be destroyed after `compressor_`.
  compression_dictionary_.reset();
  // Must be destroyed after `compression_dictionary_`.
  dictionary_ = ZstdDictionary();
  associated_reader_.Reset();
}

absl::Status ZstdWriterBase::AnnotateStatusImpl(absl::Status status) {
  if (is_open()) {
    Writer& dest = *DestWriter();
    status = dest.AnnotateStatus(std::move(status));
  }
  // The status might have been annotated by `dest` with the compressed
  // position. Clarify that the current position is the uncompressed position
  // instead of delegating to `BufferedWriter::AnnotateStatusImpl()`.
  return AnnotateOverDest(std::move(status));
}

absl::Status ZstdWriterBase::AnnotateOverDest(absl::Status status) {
  if (is_open()) {
    return Annotate(status, absl::StrCat("at uncompressed byte ", pos()));
  }
  return status;
}

void ZstdWriterBase::PledgeWriteLengthImpl(Position pledged_length) {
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
}

void ZstdWriterBase::HintWriteLengthImpl(Position hinted_length) {
  if (pledged_size_ != std::nullopt) return;
  BufferedWriter::HintWriteLengthImpl(hinted_length);
  if (ABSL_PREDICT_FALSE(!ok()) || !just_initialized_) return;
  const int src_size_hint =
      SaturatingIntCast<int>(SaturatingAdd(pos(), hinted_length));
  ZSTD_CCtx_setParameter(compressor_.get(), ZSTD_c_srcSizeHint, src_size_hint);
}

bool ZstdWriterBase::WriteInternal(absl::string_view src) {
  ABSL_DCHECK(!src.empty())
      << "Failed precondition of BufferedWriter::WriteInternal(): "
         "nothing to write";
  ABSL_DCHECK(ok())
      << "Failed precondition of BufferedWriter::WriteInternal(): " << status();
  Writer& dest = *DestWriter();
  return WriteInternal(src, dest, ZSTD_e_continue);
}

inline bool ZstdWriterBase::WriteInternal(absl::string_view src, Writer& dest,
                                          ZSTD_EndDirective end_op) {
  ABSL_DCHECK(ok())
      << "Failed precondition of ZstdWriterBase::WriteInternal(): " << status();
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
      end_op = ZSTD_e_end;
    }
    if (end_op == ZSTD_e_end) {
      if (ABSL_PREDICT_FALSE(next_pos != *pledged_size_)) {
        return Fail(absl::FailedPreconditionError(absl::StrCat(
            "Actual size does not match pledged size: ", next_pos,
            next_pos > *pledged_size_ ? " > " : " < ", *pledged_size_)));
      }
    }
  }
  const bool first_write = std::exchange(just_initialized_, false);
  if (first_write) {
    if (end_op == ZSTD_e_end) {
      const size_t max_compressed_size = ZSTD_compressBound(src.size());
      if (reserve_max_size_) {
        // Ensure that the output buffer is actually long enough.
        if (ABSL_PREDICT_FALSE(!dest.Push(max_compressed_size))) {
          return FailWithoutAnnotation(AnnotateOverDest(dest.status()));
        }
      }
      if (dest.available() >= max_compressed_size) {
        // One-shot compression, avoiding the overhead of streaming.
        const size_t result =
            ZSTD_compress2(compressor_.get(), dest.cursor(), dest.available(),
                           src.data(), src.size());
        if (ABSL_PREDICT_FALSE(ZSTD_isError(result))) {
          return Fail(absl::InternalError(absl::StrCat(
              "ZSTD_compress2() failed: ", ZSTD_getErrorName(result))));
        }
        dest.move_cursor(result);
        move_start_pos(src.size());
        compressor_.reset();
        return true;
      }
#if ZSTD_VERSION_NUMBER >= 10407
      // Promise that `src` stays stable for the whole streaming loop below,
      // avoiding allocating and copying into an internal input buffer.
      const size_t result =
          ZSTD_CCtx_setParameter(compressor_.get(), ZSTD_c_stableInBuffer, 1);
      if (ABSL_PREDICT_FALSE(ZSTD_isError(result))) {
        return Fail(absl::InternalError(absl::StrCat(
            "ZSTD_CCtx_setParameter(ZSTD_c_stableInBuffer) failed: ",
            ZSTD_getErrorName(result))));
      }
#endif
    } else if (pledged_size_ != std::nullopt) {
      // Deferred from `PledgeWriteLengthImpl()` because single-pass compression
      // (`ZSTD_compress2()` or `ZSTD_compressStream2()` with `ZSTD_e_end`)
      // derives the pledged size from `src.size()` automatically.
      const size_t result = ZSTD_CCtx_setPledgedSrcSize(
          compressor_.get(), IntCast<unsigned long long>(*pledged_size_));
      if (ABSL_PREDICT_FALSE(ZSTD_isError(result))) {
        return Fail(absl::InternalError(
            absl::StrCat("ZSTD_CCtx_setPledgedSrcSize() failed: ",
                         ZSTD_getErrorName(result))));
      }
    }
  }
  ZSTD_inBuffer input = {src.data(), src.size(), 0};
  for (;;) {
    ZSTD_outBuffer output = {dest.cursor(), dest.available(), 0};
    const size_t result =
        ZSTD_compressStream2(compressor_.get(), &output, &input, end_op);
    dest.set_cursor(static_cast<char*>(output.dst) + output.pos);
    if (result == 0) {
      ABSL_DCHECK_EQ(input.pos, input.size)
          << "ZSTD_compressStream2() returned 0 but there are still input data";
      move_start_pos(input.pos);
      if (end_op == ZSTD_e_end) compressor_.reset();
      return true;
    }
    if (ABSL_PREDICT_FALSE(ZSTD_isError(result))) {
      return Fail(absl::InternalError(absl::StrCat(
          "ZSTD_compressStream2() failed: ", ZSTD_getErrorName(result))));
    }
    if (output.pos < output.size) {
      ABSL_DCHECK_EQ(input.pos, input.size)
          << "ZSTD_compressStream2() returned but there are still input data "
             "and output space";
      move_start_pos(input.pos);
      return true;
    }
    if (ABSL_PREDICT_FALSE(!dest.Push(1, result))) {
      return FailWithoutAnnotation(AnnotateOverDest(dest.status()));
    }
  }
}

bool ZstdWriterBase::FlushBehindBuffer(absl::string_view src,
                                       FlushType flush_type) {
  ABSL_DCHECK_EQ(start_to_limit(), 0u)
      << "Failed precondition of BufferedWriter::FlushBehindBuffer(): "
         "buffer not empty";
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  Writer& dest = *DestWriter();
  return WriteInternal(src, dest, ZSTD_e_flush);
}

bool ZstdWriterBase::SupportsReadMode() {
  Writer* const dest = DestWriter();
  return dest != nullptr && dest->SupportsReadMode();
}

Reader* ZstdWriterBase::ReadModeBehindBuffer(Position initial_pos) {
  ABSL_DCHECK_EQ(start_to_limit(), 0u)
      << "Failed precondition of BufferedWriter::ReadModeBehindBuffer(): "
         "buffer not empty";
  if (ABSL_PREDICT_FALSE(!ZstdWriterBase::FlushBehindBuffer(
          absl::string_view(), FlushType::kFromObject))) {
    return nullptr;
  }
  Writer& dest = *DestWriter();
  Reader* const compressed_reader = dest.ReadMode(initial_compressed_pos_);
  if (ABSL_PREDICT_FALSE(compressed_reader == nullptr)) {
    FailWithoutAnnotation(AnnotateOverDest(dest.status()));
    return nullptr;
  }
  ZstdReader<>* const reader = associated_reader_.ResetReader(
      compressed_reader,
      ZstdReaderBase::Options()
          .set_dictionary(dictionary_)
          .set_buffer_options(buffer_options())
          .set_recycling_pool_options(recycling_pool_options_));
  reader->Seek(initial_pos);
  return reader;
}

}  // namespace riegeli
