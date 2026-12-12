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

#include "riegeli/records/record_writer.h"

#include <stddef.h>
#include <stdint.h>

#include <cmath>
#include <future>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "absl/base/attributes.h"
#include "absl/base/optimization.h"
#include "absl/base/thread_annotations.h"
#include "absl/container/chunked_queue.h"
#include "absl/container/flat_hash_set.h"
#include "absl/functional/overload.h"
#include "absl/log/absl_check.h"
#include "absl/log/die_if_null.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/cord.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "google/protobuf/descriptor.h"
#include "google/protobuf/descriptor.pb.h"
#include "google/protobuf/message_lite.h"
#include "riegeli/base/arithmetic.h"
#include "riegeli/base/chain.h"
#include "riegeli/base/external_ref.h"
#include "riegeli/base/object.h"
#include "riegeli/base/options_parser.h"
#include "riegeli/base/parallelism.h"
#include "riegeli/base/status.h"
#include "riegeli/bytes/chain_writer.h"
#include "riegeli/bytes/types.h"
#include "riegeli/chunk_encoding/chunk.h"
#include "riegeli/chunk_encoding/chunk_encoder.h"
#include "riegeli/chunk_encoding/compressor_options.h"
#include "riegeli/chunk_encoding/constants.h"
#include "riegeli/chunk_encoding/deferred_encoder.h"
#include "riegeli/chunk_encoding/simple_encoder.h"
#include "riegeli/chunk_encoding/transpose_encoder.h"
#include "riegeli/messages/serialize_message.h"
#include "riegeli/records/chunk_writer.h"
#include "riegeli/records/record_position.h"
#include "riegeli/records/records_metadata.pb.h"

namespace riegeli {

namespace {

class FileDescriptorCollector {
 public:
  explicit FileDescriptorCollector(
      google::protobuf::RepeatedPtrField<google::protobuf::FileDescriptorProto>*
          file_descriptors)
      : file_descriptors_(ABSL_DIE_IF_NULL(file_descriptors)) {}

  void AddFile(const google::protobuf::FileDescriptor* file_descriptor) {
    if (!files_seen_.emplace(file_descriptor->name()).second) return;
    for (int i = 0; i < file_descriptor->dependency_count(); ++i) {
      AddFile(file_descriptor->dependency(i));
    }
    file_descriptor->CopyTo(file_descriptors_->Add());
  }

 private:
  google::protobuf::RepeatedPtrField<google::protobuf::FileDescriptorProto>*
      file_descriptors_;
  absl::flat_hash_set<std::string> files_seen_;
};

}  // namespace

void SetRecordType(const google::protobuf::Descriptor& descriptor,
                   RecordsMetadata& metadata) {
  metadata.set_record_type_name(descriptor.full_name());
  metadata.clear_file_descriptor();
  FileDescriptorCollector collector(metadata.mutable_file_descriptor());
  collector.AddFile(descriptor.file());
}

absl::Status RecordWriterBase::Options::FromString(absl::string_view text) {
  std::string compressor_text;
  OptionsParser options_parser;
  options_parser.AddOption("default", ValueParser::FailIfAnySeen());
  options_parser.AddOption(
      "transpose",
      ValueParser::Enum({{"", true}, {"true", true}, {"false", false}},
                        &transpose_));
  options_parser.AddOption("uncompressed",
                           ValueParser::CopyTo(&compressor_text));
  options_parser.AddOption("brotli", ValueParser::CopyTo(&compressor_text));
  options_parser.AddOption("zstd", ValueParser::CopyTo(&compressor_text));
  options_parser.AddOption("snappy", ValueParser::CopyTo(&compressor_text));
  options_parser.AddOption("window_log", ValueParser::CopyTo(&compressor_text));
  options_parser.AddOption("brotli_encoder",
                           ValueParser::CopyTo(&compressor_text));
  uint64_t chunk_size;
  options_parser.AddOption(
      "chunk_size",
      ValueParser::Or(
          ValueParser::Enum({{"auto", std::nullopt}}, &chunk_size_),
          ValueParser::And(
              ValueParser::Bytes(1, std::numeric_limits<uint64_t>::max(),
                                 &chunk_size),
              [this, &chunk_size](ValueParser&) {
                chunk_size_ = chunk_size;
                return true;
              })));
  options_parser.AddOption("bucket_fraction",
                           ValueParser::Real(0.0, 1.0, &bucket_fraction_));
  uint64_t padding;
  options_parser.AddOption(
      "padding",
      ValueParser::And(
          ValueParser::Or(
              ValueParser::Empty(uint64_t{kImplicitPadding}, &padding),
              ValueParser::Bytes(1, std::numeric_limits<uint64_t>::max(),
                                 &padding)),
          [this, &padding](ValueParser&) {
            set_padding(padding);
            return true;
          }));
  options_parser.AddOption(
      "initial_padding",
      ValueParser::And(
          ValueParser::Or(
              ValueParser::Empty(uint64_t{kImplicitPadding}, &padding),
              ValueParser::Bytes(1, std::numeric_limits<uint64_t>::max(),
                                 &padding)),
          [this, &padding](ValueParser&) {
            set_initial_padding(padding);
            return true;
          }));
  options_parser.AddOption(
      "final_padding",
      ValueParser::And(
          ValueParser::Or(
              ValueParser::Empty(uint64_t{kImplicitPadding}, &padding),
              ValueParser::Bytes(1, std::numeric_limits<uint64_t>::max(),
                                 &padding)),
          [this, &padding](ValueParser&) {
            set_final_padding(padding);
            return true;
          }));
  options_parser.AddOption(
      "parallelism",
      ValueParser::Int(0, std::numeric_limits<int>::max(), &parallelism_));
  if (ABSL_PREDICT_FALSE(!options_parser.FromString(text))) {
    return options_parser.status();
  }
  return compressor_options_.FromString(compressor_text);
}

void RecordWriterBase::FutureStatus::SetError(absl::Status status) {
  std::promise<absl::Status> promise;
  promise.set_value(std::move(status));
  future_ = promise.get_future();
}

class RecordWriterBase::Worker {
 public:
  explicit Worker(ChunkWriter* chunk_writer, Options&& options);

  virtual ~Worker();

  bool Close();
  virtual absl::Status status() const = 0;
  virtual absl::Status AnnotateStatus(absl::Status status) = 0;

  // Precondition for `Close()`: chunk is not open.

  // Precondition: chunk is not open.
  virtual void OpenChunk() = 0;

  // Precondition: chunk is open.
  template <typename Record>
  bool AddRecord(Record&& record);
  bool AddRecord(const google::protobuf::MessageLite& record,
                 SerializeMessageOptions serialize_options);

  // Precondition: chunk is open.
  //
  // If the result is `false` then `!ok()`.
  virtual bool CloseChunk() = 0;

  bool MaybePadToFinalBoundary();

  // Precondition: chunk is not open.
  virtual bool Flush(FlushType flush_type) = 0;

  // Precondition: chunk is not open.
  virtual FutureStatus FutureFlush(FlushType flush_type) = 0;

  virtual FutureRecordPosition LastPos() const = 0;

  virtual FutureRecordPosition Pos() const = 0;

  virtual Position EstimatedSize() const = 0;

 protected:
  void Initialize(Position initial_pos);

  virtual void Done() {}
  virtual bool ok() const = 0;
  ABSL_ATTRIBUTE_COLD bool Fail(absl::Status status);
  virtual bool FailWithoutAnnotation(absl::Status status) = 0;

  virtual bool WriteSignature() = 0;
  virtual bool WriteMetadata() = 0;
  virtual bool WritePadding(Position padding) = 0;

  std::unique_ptr<ChunkEncoder> MakeChunkEncoder();
  void EncodeSignature(Chunk& chunk);
  absl::StatusOr<Chunk> EncodeMetadata();
  static absl::StatusOr<Chunk> EncodeChunk(ChunkEncoder& chunk_encoder);

  ObjectState state_;
  Options options_;
  // Invariant: `chunk_writer_ != nullptr`
  ChunkWriter* chunk_writer_;
  // Invariant: if chunk is open then `chunk_encoder_ != nullptr`
  std::unique_ptr<ChunkEncoder> chunk_encoder_;
};

inline RecordWriterBase::Worker::Worker(ChunkWriter* chunk_writer,
                                        Options&& options)
    : options_(std::move(options)),
      chunk_writer_(ABSL_DIE_IF_NULL(chunk_writer)),
      chunk_encoder_(MakeChunkEncoder()) {
  if (ABSL_PREDICT_FALSE(!chunk_writer_->ok())) {
    // `FailWithoutAnnotation()` is pure virtual and must not be called from the
    // constructor.
    state_.Fail(chunk_writer_->status());
  }
}

RecordWriterBase::Worker::~Worker() {}

inline bool RecordWriterBase::Worker::Close() {
  Done();
  return state_.MarkClosed();
}

inline bool RecordWriterBase::Worker::Fail(absl::Status status) {
  return FailWithoutAnnotation(AnnotateStatus(std::move(status)));
}

inline void RecordWriterBase::Worker::Initialize(Position initial_pos) {
  if (initial_pos == 0) {
    if (ABSL_PREDICT_FALSE(!WriteSignature())) return;
    if (ABSL_PREDICT_FALSE(!WriteMetadata())) return;
  } else if (options_.initial_padding() > 1) {
    WritePadding(options_.initial_padding());
  }
}

inline bool RecordWriterBase::Worker::MaybePadToFinalBoundary() {
  if (options_.final_padding() <= 1) return ok();
  return WritePadding(options_.final_padding());
}

inline std::unique_ptr<ChunkEncoder>
RecordWriterBase::Worker::MakeChunkEncoder() {
  std::unique_ptr<ChunkEncoder> chunk_encoder;
  if (options_.transpose()) {
    const long double long_double_bucket_size =
        std::round(static_cast<long double>(options_.effective_chunk_size()) *
                   static_cast<long double>(options_.bucket_fraction()));
    const uint64_t bucket_size =
        ABSL_PREDICT_FALSE(
            long_double_bucket_size >=
            static_cast<long double>(std::numeric_limits<uint64_t>::max()))
            ? std::numeric_limits<uint64_t>::max()
        : ABSL_PREDICT_TRUE(long_double_bucket_size >= 1.0L)
            ? static_cast<uint64_t>(long_double_bucket_size)
            : uint64_t{1};
    chunk_encoder = std::make_unique<TransposeEncoder>(
        options_.compressor_options(),
        TransposeEncoder::TuningOptions()
            .set_bucket_size(bucket_size)
            .set_recycling_pool_options(options_.recycling_pool_options()));
  } else {
    chunk_encoder = std::make_unique<SimpleEncoder>(
        options_.compressor_options(),
        SimpleEncoder::TuningOptions()
            .set_size_hint(options_.effective_chunk_size())
            .set_recycling_pool_options(options_.recycling_pool_options()));
  }
  if (options_.parallelism() == 0) {
    return chunk_encoder;
  } else {
    return std::make_unique<DeferredEncoder>(std::move(chunk_encoder));
  }
}

inline void RecordWriterBase::Worker::EncodeSignature(Chunk& chunk) {
  chunk.header = ChunkHeader(chunk.data, ChunkType::kFileSignature, 0, 0);
}

inline absl::StatusOr<Chunk> RecordWriterBase::Worker::EncodeMetadata() {
  TransposeEncoder transpose_encoder(
      options_.compressor_options(),
      TransposeEncoder::TuningOptions().set_recycling_pool_options(
          options_.recycling_pool_options()));
  if (ABSL_PREDICT_FALSE(
          options_.metadata() != std::nullopt
              ? !transpose_encoder.AddRecord(*options_.metadata())
              : !transpose_encoder.AddRecord(
                    *options_.serialized_metadata()))) {
    return transpose_encoder.status();
  }
  Chunk chunk;
  ChainWriter<> data_writer(&chunk.data);
  ChunkType chunk_type;
  uint64_t num_records;
  uint64_t decoded_data_size;
  if (ABSL_PREDICT_FALSE(!transpose_encoder.EncodeAndClose(
          data_writer, chunk_type, num_records, decoded_data_size))) {
    return transpose_encoder.status();
  }
  if (ABSL_PREDICT_FALSE(!data_writer.Close())) {
    return data_writer.status();
  }
  chunk.header =
      ChunkHeader(chunk.data, ChunkType::kFileMetadata, 0, decoded_data_size);
  return chunk;
}

template <typename Record>
inline bool RecordWriterBase::Worker::AddRecord(Record&& record) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  if (ABSL_PREDICT_FALSE(
          !chunk_encoder_->AddRecord(std::forward<Record>(record)))) {
    return Fail(chunk_encoder_->status());
  }
  return true;
}

inline bool RecordWriterBase::Worker::AddRecord(
    const google::protobuf::MessageLite& record,
    SerializeMessageOptions serialize_options) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  if (ABSL_PREDICT_FALSE(
          !chunk_encoder_->AddRecord(record, serialize_options))) {
    return Fail(chunk_encoder_->status());
  }
  return true;
}

inline absl::StatusOr<Chunk> RecordWriterBase::Worker::EncodeChunk(
    ChunkEncoder& chunk_encoder) {
  Chunk chunk;
  ChunkType chunk_type;
  uint64_t num_records;
  uint64_t decoded_data_size;
  ChainWriter<> data_writer(&chunk.data);
  if (ABSL_PREDICT_FALSE(!chunk_encoder.EncodeAndClose(
          data_writer, chunk_type, num_records, decoded_data_size))) {
    return chunk_encoder.status();
  }
  if (ABSL_PREDICT_FALSE(!data_writer.Close())) {
    return data_writer.status();
  }
  chunk.header =
      ChunkHeader(chunk.data, chunk_type, num_records, decoded_data_size);
  return chunk;
}

class RecordWriterBase::SerialWorker : public Worker {
 public:
  explicit SerialWorker(ChunkWriter* chunk_writer, Options&& options);

  absl::Status status() const override;
  ABSL_ATTRIBUTE_COLD absl::Status AnnotateStatus(absl::Status status) override;

  void OpenChunk() override { chunk_encoder_->Clear(); }
  bool CloseChunk() override;
  bool Flush(FlushType flush_type) override;
  FutureStatus FutureFlush(FlushType flush_type) override;
  FutureRecordPosition LastPos() const override;
  FutureRecordPosition Pos() const override;
  Position EstimatedSize() const override;

 protected:
  bool ok() const override;
  ABSL_ATTRIBUTE_COLD bool FailWithoutAnnotation(absl::Status status) override;

  bool WriteSignature() override;
  bool WriteMetadata() override;
  bool WritePadding(Position padding) override;
};

inline RecordWriterBase::SerialWorker::SerialWorker(ChunkWriter* chunk_writer,
                                                    Options&& options)
    : Worker(chunk_writer, std::move(options)) {
  Initialize(chunk_writer_->pos());
}

inline bool RecordWriterBase::SerialWorker::ok() const { return state_.ok(); }

inline absl::Status RecordWriterBase::SerialWorker::status() const {
  return state_.status();
}

bool RecordWriterBase::SerialWorker::FailWithoutAnnotation(
    absl::Status status) {
  return state_.Fail(std::move(status));
}

absl::Status RecordWriterBase::SerialWorker::AnnotateStatus(
    absl::Status status) {
  return chunk_writer_->AnnotateStatus(std::move(status));
}

bool RecordWriterBase::SerialWorker::WriteSignature() {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  Chunk chunk;
  EncodeSignature(chunk);
  if (ABSL_PREDICT_FALSE(!chunk_writer_->WriteChunk(chunk))) {
    return FailWithoutAnnotation(chunk_writer_->status());
  }
  return true;
}

bool RecordWriterBase::SerialWorker::WriteMetadata() {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  if (options_.metadata() == std::nullopt &&
      options_.serialized_metadata() == std::nullopt) {
    return true;
  }
  absl::StatusOr<Chunk> chunk = EncodeMetadata();
  if (ABSL_PREDICT_FALSE(!chunk.ok())) {
    return Fail(std::move(chunk).status());
  }
  if (ABSL_PREDICT_FALSE(!chunk_writer_->WriteChunk(*chunk))) {
    return FailWithoutAnnotation(chunk_writer_->status());
  }
  return true;
}

bool RecordWriterBase::SerialWorker::CloseChunk() {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  absl::StatusOr<Chunk> chunk = EncodeChunk(*chunk_encoder_);
  if (ABSL_PREDICT_FALSE(!chunk.ok())) {
    return Fail(std::move(chunk).status());
  }
  if (ABSL_PREDICT_FALSE(!chunk_writer_->WriteChunk(*chunk))) {
    return FailWithoutAnnotation(chunk_writer_->status());
  }
  return true;
}

bool RecordWriterBase::SerialWorker::WritePadding(Position padding) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  if (ABSL_PREDICT_FALSE(!chunk_writer_->WritePadding(padding))) {
    return FailWithoutAnnotation(chunk_writer_->status());
  }
  return true;
}

bool RecordWriterBase::SerialWorker::Flush(FlushType flush_type) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  if (ABSL_PREDICT_FALSE(!chunk_writer_->Flush(flush_type))) {
    return FailWithoutAnnotation(chunk_writer_->status());
  }
  return true;
}

RecordWriterBase::FutureStatus RecordWriterBase::SerialWorker::FutureFlush(
    FlushType flush_type) {
  if (ABSL_PREDICT_FALSE(!Flush(flush_type))) return FutureStatus(status());
  return FutureStatus();
}

FutureRecordPosition RecordWriterBase::SerialWorker::LastPos() const {
  ABSL_DCHECK_GT(chunk_encoder_->num_records(), 0u)
      << "Failed invariant of RecordWriterBase::SerialWorker: "
         "last position should be valid but no record was encoded";
  return RecordPosition(chunk_writer_->pos(),
                        chunk_encoder_->num_records() - 1);
}

FutureRecordPosition RecordWriterBase::SerialWorker::Pos() const {
  return RecordPosition(chunk_writer_->pos(), chunk_encoder_->num_records());
}

Position RecordWriterBase::SerialWorker::EstimatedSize() const {
  return chunk_writer_->pos();
}

// `ParallelWorker` uses parallelism internally, but the class is still only
// thread-compatible, not thread-safe.
class RecordWriterBase::ParallelWorker : public Worker {
 public:
  explicit ParallelWorker(ChunkWriter* chunk_writer, Options&& options);

  ~ParallelWorker();

  absl::Status status() const override;
  ABSL_ATTRIBUTE_COLD absl::Status AnnotateStatus(absl::Status status) override;

  void OpenChunk() override { chunk_encoder_ = MakeChunkEncoder(); }
  bool CloseChunk() override;
  bool Flush(FlushType flush_type) override;
  FutureStatus FutureFlush(FlushType flush_type) override;
  FutureRecordPosition LastPos() const override;
  FutureRecordPosition Pos() const override;
  Position EstimatedSize() const override;

 protected:
  void Done() override;
  bool ok() const override;
  ABSL_ATTRIBUTE_COLD bool FailWithoutAnnotation(absl::Status status) override;

  bool WriteSignature() override;
  bool WriteMetadata() override;
  bool WritePadding(Position padding) override;

 private:
  // A request to the chunk writer task.
  struct DoneRequest {
    std::promise<void> done;
  };
  struct AnnotateStatusRequest {
    absl::Status status;
    std::promise<absl::Status> done;
  };
  struct WriteChunkRequest {
    std::shared_future<ChunkHeader> chunk_header;
    std::optional<absl::StatusOr<Chunk>> encoded_chunk;
  };
  struct WritePaddingRequest {
    Position padding;
  };
  struct FlushRequest {
    FlushType flush_type;
    std::promise<absl::Status> done;
  };
  using ChunkWriterRequest =
      std::variant<DoneRequest, AnnotateStatusRequest, WriteChunkRequest,
                   WritePaddingRequest, FlushRequest>;

  bool HasCapacityForRequest() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  bool IsFrontRequestReady() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  // Processes ready requests from `chunk_writer_requests_` in order. Assumes
  // the front request is ready and not a `DoneRequest`, and no other
  // `DrainRequests()` task is running.
  void DrainRequests();
  // Appends a ready non-`DoneRequest` to `chunk_writer_requests_` and schedules
  // `DrainRequests()` if the queue was empty.
  void EnqueueReadyRequest(ChunkWriterRequest&& request);
  // Appends a pending `WriteChunkRequest` to `chunk_writer_requests_` and
  // schedules `encode()` asynchronously to populate it.
  template <typename Encode>
  void EnqueueChunkToEncode(Encode&& encode);
  void FinishEncodingChunk(WriteChunkRequest* request,
                           absl::StatusOr<Chunk>&& encoded_chunk);
  records_internal::FutureChunkBegin ChunkBegin() const;

  mutable absl::Mutex mutex_;
  // Invariant: the request currently being processed stays at `front()` until
  // processing finishes, and a `DrainRequests()` task is running or scheduled
  // when `IsFrontRequestReady()` is `true`.
  absl::chunked_queue<ChunkWriterRequest> chunk_writer_requests_
      ABSL_GUARDED_BY(mutex_);
  // Position before handling `chunk_writer_requests_`.
  Position pos_before_chunks_ ABSL_GUARDED_BY(mutex_);
};

inline RecordWriterBase::ParallelWorker::ParallelWorker(
    ChunkWriter* chunk_writer, Options&& options)
    : Worker(chunk_writer, std::move(options)),
      pos_before_chunks_(chunk_writer_->pos()) {
  Initialize(pos_before_chunks_);
}

inline void RecordWriterBase::ParallelWorker::DrainRequests() {
  const auto visitor = absl::Overload{
      [](DoneRequest&) {
        // Handled below before releasing `mutex_`.
        ABSL_UNREACHABLE();
      },
      [this](AnnotateStatusRequest& request) {
        request.done.set_value(chunk_writer_->AnnotateStatus(request.status));
      },
      [this](WriteChunkRequest& request) {
        ABSL_DCHECK(request.encoded_chunk != std::nullopt)
            << "Failed invariant of RecordWriterBase::ParallelWorker: "
               "WriteChunkRequest processed before encoding completed";
        if (ABSL_PREDICT_FALSE(!ok())) return;
        if (ABSL_PREDICT_FALSE(!request.encoded_chunk->ok())) {
          // Annotate directly instead of calling `Fail()`, which would
          // enqueue an `AnnotateStatusRequest` and deadlock `DrainRequests()`.
          FailWithoutAnnotation(chunk_writer_->AnnotateStatus(
              std::move(*request.encoded_chunk).status()));
          return;
        }
        if (ABSL_PREDICT_FALSE(
                !chunk_writer_->WriteChunk(**request.encoded_chunk))) {
          FailWithoutAnnotation(chunk_writer_->status());
        }
      },
      [this](WritePaddingRequest& request) {
        if (ABSL_PREDICT_FALSE(!ok())) return;
        if (ABSL_PREDICT_FALSE(!chunk_writer_->WritePadding(request.padding))) {
          FailWithoutAnnotation(chunk_writer_->status());
        }
      },
      [this](FlushRequest& request) {
        if (ABSL_PREDICT_FALSE(!ok())) {
          request.done.set_value(status());
          return;
        }
        if (ABSL_PREDICT_FALSE(!chunk_writer_->Flush(request.flush_type))) {
          FailWithoutAnnotation(chunk_writer_->status());
          request.done.set_value(status());
          return;
        }
        request.done.set_value(absl::OkStatus());
      },
  };

  ChunkWriterRequest* queued_request;
  {
    absl::MutexLock lock(mutex_);
    ABSL_DCHECK(IsFrontRequestReady())
        << "Failed precondition of "
           "RecordWriterBase::ParallelWorker::DrainRequests(): "
           "front request not ready";
    ABSL_DCHECK(
        !std::holds_alternative<DoneRequest>(chunk_writer_requests_.front()))
        << "Failed precondition of "
           "RecordWriterBase::ParallelWorker::DrainRequests(): "
           "DoneRequest cannot be the initial front request";
    queued_request = &chunk_writer_requests_.front();
  }
  std::optional<std::promise<void>> done;
  for (;;) {
    std::visit(visitor, *queued_request);
    absl::MutexLock lock(mutex_);
    chunk_writer_requests_.pop_front();
    pos_before_chunks_ = chunk_writer_->pos();
    if (!IsFrontRequestReady()) return;
    if (DoneRequest* const done_request =
            std::get_if<DoneRequest>(&chunk_writer_requests_.front())) {
      // Pop `DoneRequest` and release `mutex_` before notifying `done`,
      // because `Done()` may destroy `*this` as soon as `done` is satisfied.
      done.emplace(std::move(done_request->done));
      chunk_writer_requests_.pop_front();
      ABSL_DCHECK(chunk_writer_requests_.empty())
          << "Failed invariant of RecordWriterBase::ParallelWorker: "
             "requests queued after DoneRequest";
      break;
    }
    queued_request = &chunk_writer_requests_.front();
  }
  done->set_value();
}

RecordWriterBase::ParallelWorker::~ParallelWorker() { Done(); }

void RecordWriterBase::ParallelWorker::Done() {
  std::promise<void> done_promise;
  std::future<void> done_future;
  {
    absl::MutexLock lock(mutex_);
    if (chunk_writer_requests_.empty()) return;
    done_future = done_promise.get_future();
    chunk_writer_requests_.emplace_back(DoneRequest{std::move(done_promise)});
  }
  done_future.get();
}

inline bool RecordWriterBase::ParallelWorker::ok() const {
  absl::MutexLock lock(mutex_);
  return state_.ok();
}

inline absl::Status RecordWriterBase::ParallelWorker::status() const {
  absl::MutexLock lock(mutex_);
  return state_.status();
}

bool RecordWriterBase::ParallelWorker::FailWithoutAnnotation(
    absl::Status status) {
  absl::MutexLock lock(mutex_);
  return state_.Fail(std::move(status));
}

absl::Status RecordWriterBase::ParallelWorker::AnnotateStatus(
    absl::Status status) {
  std::promise<absl::Status> done_promise;
  std::future<absl::Status> done_future = done_promise.get_future();
  EnqueueReadyRequest(
      AnnotateStatusRequest{std::move(status), std::move(done_promise)});
  return done_future.get();
}

inline bool RecordWriterBase::ParallelWorker::HasCapacityForRequest() const {
  return chunk_writer_requests_.size() <
         IntCast<size_t>(options_.parallelism());
}

inline bool RecordWriterBase::ParallelWorker::IsFrontRequestReady() const {
  if (chunk_writer_requests_.empty()) return false;
  if (const WriteChunkRequest* const request =
          std::get_if<WriteChunkRequest>(&chunk_writer_requests_.front())) {
    return request->encoded_chunk != std::nullopt;
  }
  return true;
}

inline void RecordWriterBase::ParallelWorker::EnqueueReadyRequest(
    ChunkWriterRequest&& request) {
  bool schedule_writer;
  {
    absl::MutexLock lock(
        mutex_, absl::Condition(this, &ParallelWorker::HasCapacityForRequest));
    schedule_writer = chunk_writer_requests_.empty();
    chunk_writer_requests_.push_back(std::move(request));
  }
  if (schedule_writer) {
    parallelism_internal::Schedule([this] { DrainRequests(); });
  }
}

inline void RecordWriterBase::ParallelWorker::FinishEncodingChunk(
    WriteChunkRequest* request, absl::StatusOr<Chunk>&& encoded_chunk) {
  bool run_writer;
  {
    absl::MutexLock lock(mutex_);
    ABSL_DCHECK(!chunk_writer_requests_.empty())
        << "Failed invariant of RecordWriterBase::ParallelWorker: "
           "empty queue while finishing chunk encoding";
    ABSL_DCHECK(request->encoded_chunk == std::nullopt)
        << "Failed invariant of RecordWriterBase::ParallelWorker: "
           "chunk already encoded";
    request->encoded_chunk = std::move(encoded_chunk);
    run_writer = std::get_if<WriteChunkRequest>(
                     &chunk_writer_requests_.front()) == request;
  }
  // Run `DrainRequests()` inline on this worker thread to avoid an extra
  // thread-pool hop.
  if (run_writer) DrainRequests();
}

bool RecordWriterBase::ParallelWorker::WriteSignature() {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  Chunk chunk;
  EncodeSignature(chunk);
  std::promise<ChunkHeader> chunk_header_promise;
  chunk_header_promise.set_value(chunk.header);
  EnqueueReadyRequest(
      WriteChunkRequest{chunk_header_promise.get_future(),
                        absl::StatusOr<Chunk>(std::move(chunk))});
  return true;
}

template <typename Encode>
inline void RecordWriterBase::ParallelWorker::EnqueueChunkToEncode(
    Encode&& encode) {
  std::promise<ChunkHeader> chunk_header_promise;
  WriteChunkRequest* request;
  {
    absl::MutexLock lock(
        mutex_, absl::Condition(this, &ParallelWorker::HasCapacityForRequest));
    // `absl::chunked_queue` guarantees pointer stability across
    // `emplace_back()` and `pop_front()` of other elements, and
    // `DrainRequests()` does not pop `*request` until `FinishEncodingChunk()`
    // sets `request->encoded_chunk`.
    request = &std::get<WriteChunkRequest>(chunk_writer_requests_.emplace_back(
        WriteChunkRequest{chunk_header_promise.get_future(), std::nullopt}));
  }
  parallelism_internal::Schedule(
      [this, encode = std::forward<Encode>(encode),
       chunk_header_promise = std::move(chunk_header_promise),
       request]() mutable {
        absl::StatusOr<Chunk> encoded_chunk;
        {
          // Destroy `encode` (e.g. `ChunkEncoder`) before publishing the chunk
          // and potentially running `DrainRequests()` inline.
          auto local_encode = std::move(encode);
          if (ABSL_PREDICT_TRUE(ok())) {
            encoded_chunk = std::move(local_encode)();
          }
        }
        chunk_header_promise.set_value(
            ABSL_PREDICT_TRUE(encoded_chunk.ok())
                ? encoded_chunk->header
                // Publish a valid empty header so any `FutureRecordPosition`
                // waiting on `chunk_header_promise` does not read uninitialized
                // data.
                : ChunkHeader(Chain(), ChunkType::kPadding, 0, 0));
        FinishEncodingChunk(request, std::move(encoded_chunk));
      });
}

bool RecordWriterBase::ParallelWorker::WriteMetadata() {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  if (options_.metadata() == std::nullopt &&
      options_.serialized_metadata() == std::nullopt) {
    return true;
  }
  EnqueueChunkToEncode([this] { return EncodeMetadata(); });
  return true;
}

bool RecordWriterBase::ParallelWorker::CloseChunk() {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  EnqueueChunkToEncode([chunk_encoder = std::move(chunk_encoder_)] {
    return EncodeChunk(*chunk_encoder);
  });
  return true;
}

bool RecordWriterBase::ParallelWorker::WritePadding(Position padding) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  EnqueueReadyRequest(WritePaddingRequest{padding});
  return true;
}

bool RecordWriterBase::ParallelWorker::Flush(FlushType flush_type) {
  return FutureFlush(flush_type).get().ok();
}

RecordWriterBase::FutureStatus RecordWriterBase::ParallelWorker::FutureFlush(
    FlushType flush_type) {
  std::promise<absl::Status> done_promise;
  FutureStatus done_future(done_promise.get_future());
  EnqueueReadyRequest(FlushRequest{flush_type, std::move(done_promise)});
  return done_future;
}

inline records_internal::FutureChunkBegin
RecordWriterBase::ParallelWorker::ChunkBegin() const {
  struct Visitor {
    void operator()(const DoneRequest&) {}
    void operator()(const AnnotateStatusRequest&) {}
    void operator()(const WriteChunkRequest& request) {
      actions.emplace_back(request.chunk_header);
    }
    void operator()(const WritePaddingRequest& request) {
      actions.emplace_back(
          records_internal::FutureChunkBegin::WritePadding{request.padding});
    }
    void operator()(const FlushRequest&) {}

    std::vector<records_internal::FutureChunkBegin::Action> actions;
  };
  Visitor visitor;
  absl::MutexLock lock(mutex_);
  if (ABSL_PREDICT_FALSE(!state_.ok())) {
    // `pos_before_chunks_` may not be a valid chunk boundary after a failed
    // write, so skip pending actions instead of calling `ChunkEnd()`.
    return records_internal::FutureChunkBegin(pos_before_chunks_);
  }
  visitor.actions.reserve(chunk_writer_requests_.size());
  for (const ChunkWriterRequest& request : chunk_writer_requests_) {
    std::visit(visitor, request);
  }
  return records_internal::FutureChunkBegin(pos_before_chunks_,
                                            std::move(visitor.actions));
}

FutureRecordPosition RecordWriterBase::ParallelWorker::LastPos() const {
  ABSL_DCHECK(chunk_encoder_ != nullptr)
      << "Failed invariant of RecordWriterBase::ParallelWorker: "
         "last position should be valid but chunk is closed";
  ABSL_DCHECK_GT(chunk_encoder_->num_records(), 0u)
      << "Failed invariant of RecordWriterBase::ParallelWorker: "
         "last position should be valid but no record was encoded";
  return FutureRecordPosition(ChunkBegin(), chunk_encoder_->num_records() - 1);
}

FutureRecordPosition RecordWriterBase::ParallelWorker::Pos() const {
  // `chunk_encoder_` is `nullptr` when the current chunk is closed, e.g. when
  // `RecordWriter` is closed or if `RecordWriter::Flush()` failed.
  return FutureRecordPosition(ChunkBegin(),
                              ABSL_PREDICT_FALSE(chunk_encoder_ == nullptr)
                                  ? uint64_t{0}
                                  : chunk_encoder_->num_records());
}

Position RecordWriterBase::ParallelWorker::EstimatedSize() const {
  absl::MutexLock lock(mutex_);
  return pos_before_chunks_;
}

RecordWriterBase::RecordWriterBase(Closed) noexcept : Object(kClosed) {}

RecordWriterBase::RecordWriterBase() noexcept {}

void RecordWriterBase::Reset(Closed) {
  DoneBackground();
  Object::Reset(kClosed);
  desired_chunk_size_ = 0;
  chunk_size_so_far_ = 0;
  last_record_ = LastRecordIsInvalid();
}

void RecordWriterBase::Reset() {
  DoneBackground();
  Object::Reset();
  desired_chunk_size_ = 0;
  chunk_size_so_far_ = 0;
  last_record_ = LastRecordIsInvalid();
}

RecordWriterBase::RecordWriterBase(RecordWriterBase&& that) noexcept
    : Object(static_cast<Object&&>(that)),
      desired_chunk_size_(that.desired_chunk_size_),
      chunk_size_so_far_(that.chunk_size_so_far_),
      last_record_(std::exchange(that.last_record_, LastRecordIsInvalid())),
      worker_(std::move(that.worker_)) {}

RecordWriterBase& RecordWriterBase::operator=(
    RecordWriterBase&& that) noexcept {
  if (ABSL_PREDICT_TRUE(&that != this)) {
    DoneBackground();
    Object::operator=(static_cast<Object&&>(that));
    desired_chunk_size_ = that.desired_chunk_size_;
    chunk_size_so_far_ = that.chunk_size_so_far_;
    last_record_ = std::exchange(that.last_record_, LastRecordIsInvalid());
    worker_ = std::move(that.worker_);
  }
  return *this;
}

RecordWriterBase::~RecordWriterBase() {}

void RecordWriterBase::Initialize(ChunkWriter* dest, Options&& options) {
  ABSL_DCHECK(dest != nullptr)
      << "Failed precondition of RecordWriter: null ChunkWriter pointer";
  // Ensure that `num_records` does not overflow when `WriteRecordImpl()` keeps
  // `num_records * sizeof(uint64_t)` under `desired_chunk_size_`.
  desired_chunk_size_ = UnsignedMin(options.effective_chunk_size(),
                                    kMaxNumRecords * sizeof(uint64_t));
  if (options.parallelism() == 0) {
    worker_ = std::make_unique<SerialWorker>(dest, std::move(options));
  } else {
    worker_ = std::make_unique<ParallelWorker>(dest, std::move(options));
  }
  if (absl::Status status = worker_->status();
      ABSL_PREDICT_FALSE(!status.ok())) {
    FailWithoutAnnotation(std::move(status));
  }
}

void RecordWriterBase::Done() {
  if (ABSL_PREDICT_FALSE(worker_ == nullptr)) {
    ABSL_DCHECK(!is_open()) << "Failed invariant of RecordWriterBase: "
                               "null worker_ but RecordWriterBase is_open()";
    return;
  }
  if (chunk_size_so_far_ > 0) {
    if (std::holds_alternative<LastRecordIsValid>(last_record_)) {
      last_record_ = LastRecordIsValidAt{worker_->LastPos()};
    }
    if (ABSL_PREDICT_FALSE(!worker_->CloseChunk())) {
      FailWithoutAnnotation(worker_->status());
    }
    chunk_size_so_far_ = 0;
  }
  if (ABSL_PREDICT_FALSE(!worker_->MaybePadToFinalBoundary())) {
    FailWithoutAnnotation(worker_->status());
  }
  if (ABSL_PREDICT_FALSE(!worker_->Close())) {
    FailWithoutAnnotation(worker_->status());
  }
}

void RecordWriterBase::DoneBackground() { worker_.reset(); }

absl::Status RecordWriterBase::AnnotateStatusImpl(absl::Status status) {
  if (is_open()) {
    ABSL_DCHECK(worker_ != nullptr)
        << "Failed invariant of RecordWriterBase: "
           "null worker_ but RecordWriterBase is_open()";
    status = worker_->AnnotateStatus(std::move(status));
  }
  return AnnotateOverDest(std::move(status));
}

absl::Status RecordWriterBase::AnnotateOverDest(absl::Status status) {
  return Annotate(status, absl::StrCat("at record ", Pos().get()));
}

bool RecordWriterBase::WriteRecord(const google::protobuf::MessageLite& record,
                                   SerializeMessageOptions serialize_options) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  const size_t size = serialize_options.GetByteSize(record);
  return WriteRecordImpl(size, record, serialize_options);
}

bool RecordWriterBase::WriteRecord(absl::string_view record) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  return WriteRecordImpl(record.size(), record);
}

bool RecordWriterBase::WriteRecord(ExternalRef record) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  const size_t size = record.size();
  return WriteRecordImpl(size, std::move(record));
}

bool RecordWriterBase::WriteRecord(const Chain& record) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  return WriteRecordImpl(record.size(), record);
}

bool RecordWriterBase::WriteRecord(Chain&& record) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  const size_t size = record.size();
  return WriteRecordImpl(size, std::move(record));
}

bool RecordWriterBase::WriteRecord(const absl::Cord& record) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  return WriteRecordImpl(record.size(), record);
}

bool RecordWriterBase::WriteRecord(absl::Cord&& record) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  const size_t size = record.size();
  return WriteRecordImpl(size, std::move(record));
}

template <typename... Args>
inline bool RecordWriterBase::WriteRecordImpl(size_t size, Args&&... args) {
  last_record_ = LastRecordIsInvalid();
  // Decoding a chunk writes records to one array, and their positions to
  // another array. We limit the size of both arrays together, to include
  // attempts to accumulate an unbounded number of empty records.
  const uint64_t added_size = uint64_t{size} + uint64_t{sizeof(uint64_t)};
  if (ABSL_PREDICT_FALSE(chunk_size_so_far_ + added_size >
                         desired_chunk_size_) &&
      chunk_size_so_far_ > 0) {
    if (ABSL_PREDICT_FALSE(!worker_->CloseChunk())) {
      return FailWithoutAnnotation(worker_->status());
    }
    worker_->OpenChunk();
    chunk_size_so_far_ = 0;
  }
  chunk_size_so_far_ += added_size;
  if (ABSL_PREDICT_FALSE(!worker_->AddRecord(std::forward<Args>(args)...))) {
    return FailWithoutAnnotation(worker_->status());
  }
  if (ABSL_PREDICT_FALSE(chunk_size_so_far_ + uint64_t{sizeof(uint64_t)} >
                         desired_chunk_size_)) {
    // No more records will fit in this chunk, most likely a single record
    // exceeds the desired chunk size. Write the chunk now to avoid keeping a
    // large chunk in memory.
    last_record_ = LastRecordIsValidAt{worker_->LastPos()};
    if (ABSL_PREDICT_FALSE(!worker_->CloseChunk())) {
      return FailWithoutAnnotation(worker_->status());
    }
    worker_->OpenChunk();
    chunk_size_so_far_ = 0;
    return true;
  }
  last_record_ = LastRecordIsValid();
  return true;
}

bool RecordWriterBase::Flush(FlushType flush_type) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  if (chunk_size_so_far_ > 0) {
    if (std::holds_alternative<LastRecordIsValid>(last_record_)) {
      last_record_ = LastRecordIsValidAt{worker_->LastPos()};
    }
    if (ABSL_PREDICT_FALSE(!worker_->CloseChunk())) {
      return FailWithoutAnnotation(worker_->status());
    }
  }
  if (ABSL_PREDICT_FALSE(!worker_->MaybePadToFinalBoundary())) {
    return FailWithoutAnnotation(worker_->status());
  }
  if (flush_type != FlushType::kFromObject || IsOwning()) {
    if (ABSL_PREDICT_FALSE(!worker_->Flush(flush_type))) {
      return FailWithoutAnnotation(worker_->status());
    }
  }
  if (chunk_size_so_far_ > 0) {
    worker_->OpenChunk();
    chunk_size_so_far_ = 0;
  }
  return true;
}

RecordWriterBase::FutureStatus RecordWriterBase::FutureFlush(
    FlushType flush_type) {
  if (ABSL_PREDICT_FALSE(!ok())) return FutureStatus(status());
  if (chunk_size_so_far_ > 0) {
    if (std::holds_alternative<LastRecordIsValid>(last_record_)) {
      last_record_ = LastRecordIsValidAt{worker_->LastPos()};
    }
    if (ABSL_PREDICT_FALSE(!worker_->CloseChunk())) {
      FailWithoutAnnotation(worker_->status());
      return FutureStatus(status());
    }
  }
  if (ABSL_PREDICT_FALSE(!worker_->MaybePadToFinalBoundary())) {
    FailWithoutAnnotation(worker_->status());
    return FutureStatus(status());
  }
  FutureStatus result;
  if (flush_type != FlushType::kFromObject || IsOwning()) {
    result = worker_->FutureFlush(flush_type);
  }
  if (chunk_size_so_far_ > 0) {
    worker_->OpenChunk();
    chunk_size_so_far_ = 0;
  }
  return result;
}

FutureRecordPosition RecordWriterBase::LastPos() const {
  ABSL_DCHECK(last_record_is_valid())
      << "Failed precondition of RecordWriterBase::LastPos(): "
         "no record was recently written";
  if (const LastRecordIsValidAt* const last_record_at_pos =
          std::get_if<LastRecordIsValidAt>(&last_record_)) {
    return last_record_at_pos->pos;
  }
  ABSL_DCHECK(worker_ != nullptr)
      << "Failed invariant of RecordWriterBase: "
         "last position should be valid but worker is null";
  return worker_->LastPos();
}

FutureRecordPosition RecordWriterBase::Pos() const {
  if (ABSL_PREDICT_FALSE(worker_ == nullptr)) return FutureRecordPosition();
  return worker_->Pos();
}

Position RecordWriterBase::EstimatedSize() const {
  if (ABSL_PREDICT_FALSE(worker_ == nullptr)) return 0;
  return worker_->EstimatedSize();
}

}  // namespace riegeli
