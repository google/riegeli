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

#include "riegeli/chunk_encoding/transpose_encoder.h"

#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <array>
#include <limits>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/optimization.h"
#include "absl/container/flat_hash_map.h"
#include "absl/log/absl_check.h"
#include "absl/status/status.h"
#include "absl/strings/cord.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "riegeli/base/arithmetic.h"
#include "riegeli/base/chain.h"
#include "riegeli/base/compare.h"
#include "riegeli/base/external_ref.h"
#include "riegeli/base/maker.h"
#include "riegeli/bytes/backward_writer.h"
#include "riegeli/bytes/chain_backward_writer.h"
#include "riegeli/bytes/chain_reader.h"
#include "riegeli/bytes/chain_writer.h"
#include "riegeli/bytes/cord_reader.h"
#include "riegeli/bytes/limiting_reader.h"
#include "riegeli/bytes/reader.h"
#include "riegeli/bytes/string_reader.h"
#include "riegeli/bytes/types.h"
#include "riegeli/bytes/writer.h"
#include "riegeli/chunk_encoding/chunk_encoder.h"
#include "riegeli/chunk_encoding/compressor.h"
#include "riegeli/chunk_encoding/compressor_options.h"
#include "riegeli/chunk_encoding/constants.h"
#include "riegeli/chunk_encoding/transpose_internal.h"
#include "riegeli/messages/message_wire_format.h"
#include "riegeli/varint/varint_reading.h"
#include "riegeli/varint/varint_writing.h"

namespace riegeli {

namespace {

constexpr uint32_t kInvalidPos = std::numeric_limits<uint32_t>::max();

// Maximum depth of the nested message we break into columns. Submessages with
// deeper nesting are encoded as strings.
constexpr int kMaxRecursionDepth = 100;

// Maximum capacity of `encoded_tags_` (256K tags = 1 MiB) retained for reuse
// across chunks; larger buffers are released once transitions are written or on
// `Clear()`.
constexpr size_t kMaxRetainedEncodedTags = size_t{256} << 10;

void ClearEncodedTags(std::vector<uint32_t>& encoded_tags) {
  if (encoded_tags.capacity() > kMaxRetainedEncodedTags) {
    encoded_tags = std::vector<uint32_t>();
  } else {
    encoded_tags.clear();
  }
}

// Returns `true` if `record` is a valid protocol buffer message in the
// canonical encoding. The purpose of this method is to distinguish a string
// from a submessage in the proto wire format and to perform validity checks
// that are asserted later (such as that double proto field is followed by at
// least 8 bytes of data).
//
// Note: Protocol buffer with suboptimal varint encoded tags and values (such as
// `0x87, 0x00` instead of `0x07`) would parse successfully with the default
// proto parser. This can happen for binary strings in proto. However, we need
// to produce exactly the same bytes in the output so we reject message encoded
// in non-canonical way.
// Fast path of `IsProtoMessage()` for contiguous buffers, avoiding per-field
// `Reader` virtual/state overhead and subsequent `Seek()` calls.
bool IsProtoMessageBuffer(const char* ptr, const char* limit) {
  std::vector<int> started_groups;
  while (ptr < limit) {
    uint32_t tag;
    const size_t tag_length =
        ReadCanonicalVarint32(ptr, static_cast<size_t>(limit - ptr), tag);
    if (tag_length == 0) return false;
    ptr += tag_length;
    const int field_number = GetTagFieldNumber(tag);
    if (field_number == 0) return false;
    switch (GetTagWireType(tag)) {
      case WireType::kVarint: {
        const size_t varint_length =
            SkipCanonicalVarint64(ptr, static_cast<size_t>(limit - ptr));
        if (varint_length == 0) return false;
        ptr += varint_length;
        continue;
      }
      case WireType::kFixed32:
        if (static_cast<size_t>(limit - ptr) < sizeof(uint32_t)) return false;
        ptr += sizeof(uint32_t);
        continue;
      case WireType::kFixed64:
        if (static_cast<size_t>(limit - ptr) < sizeof(uint64_t)) return false;
        ptr += sizeof(uint64_t);
        continue;
      case WireType::kLengthDelimited: {
        uint32_t length;
        const size_t length_size = ReadCanonicalVarint32(
            ptr, static_cast<size_t>(limit - ptr), length);
        if (length_size == 0) return false;
        ptr += length_size;
        if (static_cast<size_t>(limit - ptr) < length) return false;
        ptr += length;
        continue;
      }
      case WireType::kStartGroup:
        started_groups.push_back(field_number);
        continue;
      case WireType::kEndGroup:
        if (started_groups.empty() || started_groups.back() != field_number) {
          return false;
        }
        started_groups.pop_back();
        continue;
      case WireType::kInvalid6:
      case WireType::kInvalid7:
        return false;
    }
    ABSL_UNREACHABLE();
  }
  return started_groups.empty();
}

bool IsProtoMessage(Reader& record) {
  // We validate that all started proto groups are closed with endgroup tag.
  std::vector<int> started_groups;
  while (record.Pull()) {
    uint32_t tag;
    if (!ReadCanonicalVarint32(record, tag)) return false;
    const int field_number = GetTagFieldNumber(tag);
    if (field_number == 0) return false;
    switch (GetTagWireType(tag)) {
      case WireType::kVarint:
        if (!SkipCanonicalVarint64(record)) return false;
        continue;
      case WireType::kFixed32:
        if (!record.Skip(sizeof(uint32_t))) return false;
        continue;
      case WireType::kFixed64:
        if (!record.Skip(sizeof(uint64_t))) return false;
        continue;
      case WireType::kLengthDelimited: {
        uint32_t length;
        if (!ReadCanonicalVarint32(record, length) || !record.Skip(length)) {
          return false;
        }
        continue;
      }
      case WireType::kStartGroup:
        started_groups.push_back(field_number);
        continue;
      case WireType::kEndGroup:
        if (started_groups.empty() || started_groups.back() != field_number) {
          return false;
        }
        started_groups.pop_back();
        continue;
      case WireType::kInvalid6:
      case WireType::kInvalid7:
        return false;
    }
    ABSL_UNREACHABLE();
  }
  ABSL_DCHECK(record.ok()) << record.status();
  return started_groups.empty();
}

// `PriorityQueueEntry` is used in `tag_priority` to order destinations by the
// number of transitions into them.
struct PriorityQueueEntry : WithCompare<PriorityQueueEntry> {
  PriorityQueueEntry() = default;

  explicit PriorityQueueEntry(uint32_t dest_index, size_t num_transitions)
      : dest_index(dest_index), num_transitions(num_transitions) {}

  friend bool operator==(const PriorityQueueEntry& a,
                         const PriorityQueueEntry& b) {
    return a.dest_index == b.dest_index &&
           a.num_transitions == b.num_transitions;
  }
  friend StrongOrdering RIEGELI_COMPARE(const PriorityQueueEntry& a,
                                        const PriorityQueueEntry& b) {
    // Sort by `num_transitions`. Largest first.
    if (const StrongOrdering ordering =
            riegeli::Compare(b.num_transitions, a.num_transitions);
        ordering != 0) {
      return ordering;
    }
    // Break ties for reproducible ordering.
    return riegeli::Compare(a.dest_index, b.dest_index);
  }

  // Index of the destination in `tags_list_`.
  uint32_t dest_index = 0;
  // Number of transitions into destination.
  size_t num_transitions = 0;
};

}  // namespace

inline TransposeEncoder::MessageNode::MessageNode(
    chunk_encoding_internal::MessageId message_id)
    : message_id(message_id) {
  encoded_tag_pos.fill(kInvalidPos);
}

inline TransposeEncoder::NodeId::NodeId(
    chunk_encoding_internal::MessageId parent_message_id, uint32_t tag)
    : parent_message_id(parent_message_id), tag(tag) {}

inline TransposeEncoder::StateInfo::StateInfo()
    : etag_index(kInvalidPos),
      base(kInvalidPos),
      canonical_source(kInvalidPos) {}

inline TransposeEncoder::StateInfo::StateInfo(uint32_t etag_index,
                                              uint32_t base)
    : etag_index(etag_index), base(base), canonical_source(kInvalidPos) {}

inline TransposeEncoder::DestInfo::DestInfo() : pos(kInvalidPos) {}

inline TransposeEncoder::EncodedTagInfo::EncodedTagInfo(
    NodeId node_id, chunk_encoding_internal::Subtype subtype)
    : node_id(node_id),
      state_machine_pos(kInvalidPos),
      public_list_noop_pos(kInvalidPos),
      base(kInvalidPos),
      subtype(subtype) {}

inline TransposeEncoder::BufferWithMetadata::BufferWithMetadata(NodeId node_id)
    : buffer(std::make_unique<Chain>()), node_id(node_id) {}

TransposeEncoder::TransposeEncoder(CompressorOptions compressor_options,
                                   TuningOptions tuning_options)
    : compressor_options_(compressor_options),
      bucket_size_(compressor_options_.compression_type() ==
                           CompressionType::kNone
                       ? std::numeric_limits<uint64_t>::max()
                       : tuning_options.bucket_size()),
      recycling_pool_options_(tuning_options.recycling_pool_options()) {}

TransposeEncoder::~TransposeEncoder() {}

void TransposeEncoder::Clear() {
  ChunkEncoder::Clear();
  tags_list_.clear();
  ClearEncodedTags(encoded_tags_);
  for (std::vector<BufferWithMetadata>& buffers : data_) buffers.clear();
  message_stack_.clear();
  group_stack_.clear();
  message_nodes_.clear();
  nonproto_lengths_writer_.Reset();
  next_message_id_ = chunk_encoding_internal::MessageId::kRoot + 1;
}

bool TransposeEncoder::AddRecord(absl::string_view record) {
  StringReader<> reader(record);
  return AddRecordInternal(reader);
}

bool TransposeEncoder::AddRecord(ExternalRef record) {
  if (record.size() <= kMaxBytesToCopy) {
    StringReader<> reader(record);
    return AddRecordInternal(reader);
  } else {
    ChainReader<Chain> reader(riegeli::Maker<Chain>(std::move(record)));
    return AddRecordInternal(reader);
  }
}

bool TransposeEncoder::AddRecord(const Chain& record) {
  ChainReader<> reader(&record);
  return AddRecordInternal(reader);
}

bool TransposeEncoder::AddRecord(const absl::Cord& record) {
  CordReader<> reader(&record);
  return AddRecordInternal(reader);
}

bool TransposeEncoder::AddRecords(Chain records, std::vector<size_t> limits) {
  ABSL_DCHECK_EQ(limits.empty() ? 0u : limits.back(), records.size())
      << "Failed precondition of ChunkEncoder::AddRecords(): "
         "record end positions do not match concatenated record values";
  LimitingReader<ChainReader<>> record_reader(
      riegeli::Maker(&records), LimitingReaderBase::Options().set_exact_pos(0));
  for (const size_t limit : limits) {
    ABSL_DCHECK_GE(limit, record_reader.pos())
        << "Failed precondition of ChunkEncoder::AddRecords(): "
           "record end positions not sorted";
    record_reader.set_max_pos(limit);
    if (ABSL_PREDICT_FALSE(!AddRecordInternal(record_reader))) return false;
    ABSL_DCHECK_EQ(record_reader.pos(), limit)
        << "Record was not read up to its end";
  }
  const bool close_ok = record_reader.Close();
  ABSL_DCHECK(close_ok) << record_reader.status();
  return true;
}

inline bool TransposeEncoder::AddRecordInternal(Reader& record) {
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  ABSL_DCHECK(record.ok())
      << "Failed precondition of TransposeEncoder::AddRecordInternal(): "
      << record.status();
  const Position pos_before = record.pos();
  std::optional<Position> size = record.Size();
  ABSL_DCHECK(size != std::nullopt) << record.status();
  ABSL_DCHECK_LE(pos_before, *size)
      << "Current position after the end of record";
  *size -= pos_before;
  if (ABSL_PREDICT_FALSE(num_records_ == kMaxNumRecords)) {
    return Fail(absl::ResourceExhaustedError("Too many records"));
  }
  if (ABSL_PREDICT_FALSE(*size > std::numeric_limits<uint64_t>::max() -
                                     decoded_data_size_)) {
    return Fail(absl::ResourceExhaustedError("Decoded data size too large"));
  }
  ++num_records_;
  decoded_data_size_ += IntCast<uint64_t>(*size);
  bool is_proto;
  if (ABSL_PREDICT_TRUE(record.available() >= *size)) {
    is_proto = IsProtoMessageBuffer(record.cursor(), record.cursor() + *size);
  } else {
    is_proto = IsProtoMessage(record);
    const bool seek_ok = record.Seek(pos_before);
    ABSL_DCHECK(seek_ok) << record.status();
  }
  if (is_proto) {
    encoded_tags_.push_back(GetPosInTagsList(
        GetNode(NodeId(chunk_encoding_internal::MessageId::kStartOfMessage, 0)),
        chunk_encoding_internal::Subtype::kTrivial));
    return AddMessage(record);
  } else {
    Node* node =
        GetNode(NodeId(chunk_encoding_internal::MessageId::kNonProto, 0));
    encoded_tags_.push_back(
        GetPosInTagsList(node, chunk_encoding_internal::Subtype::kTrivial));
    BackwardWriter* const buffer = GetBuffer(node, BufferType::kNonProto);
    if (ABSL_PREDICT_FALSE(!record.Copy(IntCast<size_t>(*size), *buffer))) {
      return Fail(buffer->status());
    }
    if (ABSL_PREDICT_FALSE(!WriteVarint64(IntCast<uint64_t>(*size),
                                          nonproto_lengths_writer_))) {
      return Fail(nonproto_lengths_writer_.status());
    }
    return true;
  }
}

inline BackwardWriter* TransposeEncoder::GetBuffer(Node* node,
                                                   BufferType type) {
  if (!node->second.writer) {
    std::vector<BufferWithMetadata>& buffers =
        data_[static_cast<uint32_t>(type)];
    buffers.emplace_back(node->first);
    node->second.writer =
        std::make_unique<ChainBackwardWriter<>>(buffers.back().buffer.get());
  }
  return node->second.writer.get();
}

inline uint32_t TransposeEncoder::GetPosInTagsList(
    Node* node, chunk_encoding_internal::Subtype subtype) {
  ABSL_DCHECK_LT(static_cast<size_t>(subtype),
                 node->second.encoded_tag_pos.size())
      << "Subtype out of range";
  uint32_t& pos = node->second.encoded_tag_pos[static_cast<size_t>(subtype)];
  if (ABSL_PREDICT_FALSE(pos == kInvalidPos)) {
    pos = IntCast<uint32_t>(tags_list_.size());
    tags_list_.emplace_back(node->first, subtype);
  }
  return pos;
}

inline TransposeEncoder::Node* TransposeEncoder::GetNode(NodeId node_id) {
  const std::pair<absl::flat_hash_map<NodeId, MessageNode>::iterator, bool>
      insert_result = message_nodes_.try_emplace(node_id, next_message_id_);
  if (insert_result.second) ++next_message_id_;
  return &*insert_result.first;
}

// Precondition: `IsProtoMessage` returns `true` for this record.
// Note: Encoded tags are appended into `encoded_tags_` but data is prepended
// into respective buffers. `encoded_tags_` will be later traversed backwards.
inline bool TransposeEncoder::AddMessage(Reader& record) {
  chunk_encoding_internal::MessageId parent_message_id =
      chunk_encoding_internal::MessageId::kRoot;
  LimitingReader<> limited_record(&record);
  for (;;) {
    while (limited_record.Pull()) {
      uint32_t tag;
      const bool read_tag_ok = ReadVarint32(limited_record, tag);
      ABSL_DCHECK(read_tag_ok) << "Invalid tag: " << limited_record.status();
      Node* node = GetNode(NodeId(parent_message_id, tag));
      switch (GetTagWireType(tag)) {
        case WireType::kVarint: {
          // Storing value as `uint64_t[2]` instead of `uint8_t[10]` lets Clang
          // and GCC generate better code for clearing high bit of each byte.
          uint64_t value[2];
          static_assert(sizeof(value) >= kMaxLengthVarint64,
                        "value too small to hold a varint64");
          const size_t value_length =
              CopyVarint64(limited_record, reinterpret_cast<char*>(value));
          ABSL_DCHECK_GT(value_length, 0u)
              << "Invalid varint: " << limited_record.status();
          if (reinterpret_cast<const unsigned char*>(value)[0] <=
              kMaxVarintInline) {
            encoded_tags_.push_back(GetPosInTagsList(
                node, chunk_encoding_internal::Subtype::kVarintInline0 +
                          reinterpret_cast<const unsigned char*>(value)[0]));
          } else {
            encoded_tags_.push_back(GetPosInTagsList(
                node, chunk_encoding_internal::Subtype::kVarint1 +
                          IntCast<uint8_t>(value_length - 1)));
            // Clear high bit of each byte.
            for (uint64_t& word : value) word &= ~uint64_t{0x8080808080808080};
            BackwardWriter* const buffer = GetBuffer(node, BufferType::kVarint);
            if (ABSL_PREDICT_FALSE(!buffer->Write(absl::string_view(
                    reinterpret_cast<const char*>(value), value_length)))) {
              return Fail(buffer->status());
            }
          }
        } break;
        case WireType::kFixed32: {
          encoded_tags_.push_back(GetPosInTagsList(
              node, chunk_encoding_internal::Subtype::kTrivial));
          BackwardWriter* const buffer = GetBuffer(node, BufferType::kFixed32);
          if (ABSL_PREDICT_FALSE(
                  !limited_record.Copy(sizeof(uint32_t), *buffer))) {
            return Fail(buffer->status());
          }
        } break;
        case WireType::kFixed64: {
          encoded_tags_.push_back(GetPosInTagsList(
              node, chunk_encoding_internal::Subtype::kTrivial));
          BackwardWriter* const buffer = GetBuffer(node, BufferType::kFixed64);
          if (ABSL_PREDICT_FALSE(
                  !limited_record.Copy(sizeof(uint64_t), *buffer))) {
            return Fail(buffer->status());
          }
        } break;
        case WireType::kLengthDelimited: {
          const Position length_pos = limited_record.pos();
          uint32_t length;
          const bool read_length_ok = ReadVarint32(limited_record, length);
          ABSL_DCHECK(read_length_ok)
              << "Invalid length: " << limited_record.status();
          const Position value_pos = limited_record.pos();
          // Non-toplevel empty strings are treated as strings, not messages.
          // They have a simpler encoding this way (one node instead of two).
          if (length > 0 &&
              ABSL_PREDICT_TRUE(message_stack_.size() + group_stack_.size() <
                                kMaxRecursionDepth)) {
            const Position parent_max_record_pos = limited_record.max_pos();
            bool is_submessage;
            if (ABSL_PREDICT_TRUE(limited_record.available() >= length)) {
              is_submessage = IsProtoMessageBuffer(
                  limited_record.cursor(), limited_record.cursor() + length);
              if (is_submessage) {
                limited_record.set_max_length(length);
              }
            } else {
              limited_record.set_max_length(length);
              is_submessage = IsProtoMessage(limited_record);
              if (is_submessage) {
                const bool seek_ok = limited_record.Seek(value_pos);
                ABSL_DCHECK(seek_ok) << limited_record.status();
              } else {
                limited_record.set_max_pos(parent_max_record_pos);
              }
            }
            if (is_submessage) {
              encoded_tags_.push_back(GetPosInTagsList(
                  node, chunk_encoding_internal::Subtype::
                            kLengthDelimitedStartOfSubmessage));
              const uint32_t end_of_submessage_pos =
                  GetPosInTagsList(node, chunk_encoding_internal::Subtype::
                                             kLengthDelimitedEndOfSubmessage);
#if __cpp_aggregate_paren_init
              message_stack_.emplace_back(
                  end_of_submessage_pos, parent_message_id,
                  IntCast<size_t>(parent_max_record_pos));
#else
              message_stack_.push_back(
                  MessageFrame{end_of_submessage_pos, parent_message_id,
                               IntCast<size_t>(parent_max_record_pos)});
#endif
              parent_message_id = node->second.message_id;
              continue;
            }
          }
          encoded_tags_.push_back(GetPosInTagsList(
              node, chunk_encoding_internal::Subtype::kLengthDelimitedString));
          const bool seek_ok = limited_record.Seek(length_pos);
          ABSL_DCHECK(seek_ok) << limited_record.status();
          BackwardWriter* const buffer = GetBuffer(node, BufferType::kString);
          if (ABSL_PREDICT_FALSE(!limited_record.Copy(
                  IntCast<size_t>(value_pos - length_pos) + length, *buffer))) {
            return Fail(buffer->status());
          }
        } break;
        case WireType::kStartGroup: {
          encoded_tags_.push_back(GetPosInTagsList(
              node, chunk_encoding_internal::Subtype::kTrivial));
          group_stack_.push_back(parent_message_id);
          parent_message_id = node->second.message_id;
        } break;
        case WireType::kEndGroup:
          parent_message_id = group_stack_.back();
          group_stack_.pop_back();
          // Note that `parent_message_id` was updated above so the `node` does
          // not belong to `(parent_message_id, tag)` as in all the other cases.
          // But we don't reload `node` because this still works. All we need is
          // some unique consistent node.
          encoded_tags_.push_back(GetPosInTagsList(
              node, chunk_encoding_internal::Subtype::kTrivial));
          break;
        default:
          ABSL_UNREACHABLE();
      }
    }
    ABSL_DCHECK(limited_record.ok()) << limited_record.status();
    if (message_stack_.empty()) return true;
    const MessageFrame& message_frame = message_stack_.back();
    encoded_tags_.push_back(message_frame.end_of_submessage_pos);
    parent_message_id = message_frame.parent_message_id;
    limited_record.set_max_pos(message_frame.parent_max_record_pos);
    message_stack_.pop_back();
  }
}

inline bool TransposeEncoder::AddBuffer(
    std::optional<size_t> new_uncompressed_bucket_size, const Chain& buffer,
    chunk_encoding_internal::Compressor& bucket_compressor, Writer& data_writer,
    std::vector<size_t>& compressed_bucket_sizes,
    std::vector<size_t>& buffer_sizes) {
  buffer_sizes.push_back(buffer.size());
  if (new_uncompressed_bucket_size != std::nullopt) {
    if (bucket_compressor.writer().pos() > 0) {
      const Position pos_before = data_writer.pos();
      if (ABSL_PREDICT_FALSE(!bucket_compressor.EncodeAndClose(data_writer))) {
        return Fail(bucket_compressor.status());
      }
      ABSL_DCHECK_GE(data_writer.pos(), pos_before)
          << "Data writer position decreased";
      compressed_bucket_sizes.push_back(
          IntCast<size_t>(data_writer.pos() - pos_before));
    }
    bucket_compressor.Clear(
        chunk_encoding_internal::Compressor::TuningOptions()
            .set_pledged_size(*new_uncompressed_bucket_size)
            .set_recycling_pool_options(recycling_pool_options_));
  }
  if (ABSL_PREDICT_FALSE(!bucket_compressor.writer().Write(buffer))) {
    return Fail(bucket_compressor.writer().status());
  }
  return true;
}

inline bool TransposeEncoder::WriteBuffers(
    Writer& header_writer, Writer& data_writer,
    absl::flat_hash_map<NodeId, uint32_t>* buffer_pos) {
  size_t num_buffers = 0;
  for (std::vector<BufferWithMetadata>& buffers : data_) {
    // Sort buffers by length, smallest to largest.
    std::sort(
        buffers.begin(), buffers.end(),
        [](const BufferWithMetadata& a, const BufferWithMetadata& b) {
          if (a.buffer->size() != b.buffer->size()) {
            return a.buffer->size() < b.buffer->size();
          }
          if (a.node_id.parent_message_id != b.node_id.parent_message_id) {
            return a.node_id.parent_message_id < b.node_id.parent_message_id;
          }
          return a.node_id.tag < b.node_id.tag;
        });
    num_buffers += buffers.size();
  }
  const Chain& nonproto_lengths = nonproto_lengths_writer_.dest();
  if (!nonproto_lengths.empty()) ++num_buffers;

  std::vector<size_t> compressed_bucket_sizes;
  std::vector<size_t> buffer_sizes;
  buffer_sizes.reserve(num_buffers);

  chunk_encoding_internal::Compressor bucket_compressor(
      compressor_options_,
      chunk_encoding_internal::Compressor::TuningOptions()
          .set_recycling_pool_options(recycling_pool_options_));
  for (absl::Span<const BufferWithMetadata> buffers : data_) {
    // Split data into buckets.
    size_t remaining_buffers_size = 0;
    for (const BufferWithMetadata& buffer : buffers) {
      remaining_buffers_size += buffer.buffer->size();
    }

    std::vector<size_t> uncompressed_bucket_sizes;
    size_t current_bucket_size = 0;
    for (absl::Span<const BufferWithMetadata>::const_reverse_iterator iter =
             buffers.crbegin();
         iter != buffers.crend(); ++iter) {
      const size_t current_buffer_size = iter->buffer->size();
      if (current_bucket_size > 0 &&
          current_bucket_size + current_buffer_size / 2 >= bucket_size_) {
        uncompressed_bucket_sizes.push_back(current_bucket_size);
        current_bucket_size = 0;
      }
      current_bucket_size += current_buffer_size;
      remaining_buffers_size -= current_buffer_size;
      if (remaining_buffers_size <= bucket_size_ / 2) {
        current_bucket_size += remaining_buffers_size;
        break;
      }
    }
    if (current_bucket_size > 0) {
      uncompressed_bucket_sizes.push_back(current_bucket_size);
    }

    current_bucket_size = 0;
    for (const BufferWithMetadata& buffer : buffers) {
      std::optional<size_t> new_uncompressed_bucket_size;
      if (current_bucket_size == 0) {
        ABSL_DCHECK(!uncompressed_bucket_sizes.empty())
            << "Bucket sizes and buffer sizes do not match";
        current_bucket_size = uncompressed_bucket_sizes.back();
        uncompressed_bucket_sizes.pop_back();
        new_uncompressed_bucket_size = current_bucket_size;
      }
      ABSL_DCHECK_GE(current_bucket_size, buffer.buffer->size())
          << "Bucket sizes and buffer sizes do not match";
      current_bucket_size -= buffer.buffer->size();
      if (ABSL_PREDICT_FALSE(!AddBuffer(
              new_uncompressed_bucket_size, *buffer.buffer, bucket_compressor,
              data_writer, compressed_bucket_sizes, buffer_sizes))) {
        return false;
      }
      const std::pair<absl::flat_hash_map<NodeId, uint32_t>::iterator, bool>
          insert_result = buffer_pos->emplace(
              buffer.node_id, IntCast<uint32_t>(buffer_pos->size()));
      ABSL_DCHECK(insert_result.second)
          << "Field already has buffer assigned: "
          << static_cast<uint32_t>(buffer.node_id.parent_message_id) << "/"
          << buffer.node_id.tag;
    }
    ABSL_DCHECK(uncompressed_bucket_sizes.empty())
        << "Bucket sizes and buffer sizes do not match";
    ABSL_DCHECK_EQ(current_bucket_size, 0u)
        << "Bucket sizes and buffer sizes do not match";
  }
  if (!nonproto_lengths.empty()) {
    // `nonproto_lengths` is the last buffer if non-empty.
    if (ABSL_PREDICT_FALSE(!AddBuffer(nonproto_lengths.size(), nonproto_lengths,
                                      bucket_compressor, data_writer,
                                      compressed_bucket_sizes, buffer_sizes))) {
      return false;
    }
    // Note: `nonproto_lengths` needs no `buffer_pos`.
  }

  if (bucket_compressor.writer().pos() > 0) {
    // Last bucket.
    const Position pos_before = data_writer.pos();
    if (ABSL_PREDICT_FALSE(!bucket_compressor.EncodeAndClose(data_writer))) {
      return Fail(bucket_compressor.status());
    }
    ABSL_DCHECK_GE(data_writer.pos(), pos_before)
        << "Data writer position decreased";
    compressed_bucket_sizes.push_back(
        IntCast<size_t>(data_writer.pos() - pos_before));
  }

  if (ABSL_PREDICT_FALSE(!WriteVarint32(
          IntCast<uint32_t>(compressed_bucket_sizes.size()), header_writer)) ||
      ABSL_PREDICT_FALSE(!WriteVarint32(IntCast<uint32_t>(buffer_sizes.size()),
                                        header_writer))) {
    return Fail(header_writer.status());
  }
  for (const size_t length : compressed_bucket_sizes) {
    if (ABSL_PREDICT_FALSE(
            !WriteVarint64(IntCast<uint64_t>(length), header_writer))) {
      return Fail(header_writer.status());
    }
  }
  for (const size_t length : buffer_sizes) {
    if (ABSL_PREDICT_FALSE(
            !WriteVarint64(IntCast<uint64_t>(length), header_writer))) {
      return Fail(header_writer.status());
    }
  }
  return true;
}

inline bool TransposeEncoder::WriteStatesAndData(
    uint32_t max_transition, absl::Span<const StateInfo> state_machine,
    Writer& header_writer, Writer& data_writer) {
  if (!encoded_tags_.empty() &&
      tags_list_[encoded_tags_[0]].dest_info.size() == 1) {
    // There should be no implicit transition from the last state. If there was
    // one, then it would not be obvious whether to stop or continue decoding.
    // Only if transition is explicit we check whether there is more transition
    // bytes.
    absl::flat_hash_map<uint32_t, DestInfo>& dest_info =
        tags_list_[encoded_tags_[0]].dest_info;
    const uint32_t first_key = dest_info.begin()->first;
    dest_info[first_key + 1];
    ABSL_DCHECK_NE(tags_list_[encoded_tags_[0]].dest_info.size(), 1u)
        << "Number of transitions from the last state did not increase";
  }
  absl::flat_hash_map<NodeId, uint32_t> buffer_pos;
  if (ABSL_PREDICT_FALSE(
          !WriteBuffers(header_writer, data_writer, &buffer_pos))) {
    return false;
  }

  std::string subtype_to_write;
  std::vector<uint32_t> buffer_index_to_write;
  std::vector<uint32_t> base_to_write;

  base_to_write.reserve(state_machine.size());

  if (ABSL_PREDICT_FALSE(!WriteVarint32(IntCast<uint32_t>(state_machine.size()),
                                        header_writer))) {
    return Fail(header_writer.status());
  }
  for (const StateInfo state_info : state_machine) {
    if (state_info.etag_index == kInvalidPos) {
      // `kNoOp` state.
      if (ABSL_PREDICT_FALSE(!WriteVarint32(
              static_cast<uint32_t>(chunk_encoding_internal::MessageId::kNoOp),
              header_writer))) {
        return Fail(header_writer.status());
      }
      base_to_write.push_back(state_info.base);
      continue;
    }
    const EncodedTagInfo& etag_info = tags_list_[state_info.etag_index];
    NodeId node_id = etag_info.node_id;
    chunk_encoding_internal::Subtype subtype = etag_info.subtype;
    if (node_id.tag != 0) {
      const bool is_string =
          GetTagWireType(node_id.tag) == WireType::kLengthDelimited;
      if (is_string && subtype == chunk_encoding_internal::Subtype::
                                      kLengthDelimitedStartOfSubmessage) {
        if (ABSL_PREDICT_FALSE(!WriteVarint32(
                static_cast<uint32_t>(
                    chunk_encoding_internal::MessageId::kStartOfSubmessage),
                header_writer))) {
          return Fail(header_writer.status());
        }
      } else if (is_string && subtype == chunk_encoding_internal::Subtype::
                                             kLengthDelimitedEndOfSubmessage) {
        // End of submessage is encoded as `kSubmessageWireType` instead of
        // `WireType::kLengthDelimited`.
        if (ABSL_PREDICT_FALSE(!WriteVarint32(
                node_id.tag +
                    (static_cast<uint32_t>(
                         chunk_encoding_internal::kSubmessageWireType) -
                     static_cast<uint32_t>(WireType::kLengthDelimited)),
                header_writer))) {
          return Fail(header_writer.status());
        }
      } else {
        if (ABSL_PREDICT_FALSE(!WriteVarint32(node_id.tag, header_writer))) {
          return Fail(header_writer.status());
        }
        if (chunk_encoding_internal::HasSubtype(node_id.tag)) {
          subtype_to_write.push_back(static_cast<char>(subtype));
        }
        if (chunk_encoding_internal::HasDataBuffer(node_id.tag, subtype)) {
          const absl::flat_hash_map<NodeId, uint32_t>::const_iterator iter =
              buffer_pos.find(NodeId(node_id.parent_message_id, node_id.tag));
          ABSL_DCHECK(iter != buffer_pos.end())
              << "Buffer not found: "
              << static_cast<uint32_t>(node_id.parent_message_id) << "/"
              << node_id.tag;
          buffer_index_to_write.push_back(iter->second);
        }
      }
    } else {
      // `kNonProto` and `kStartOfMessage` special IDs.
      if (ABSL_PREDICT_FALSE(
              !WriteVarint32(static_cast<uint32_t>(node_id.parent_message_id),
                             header_writer))) {
        return Fail(header_writer.status());
      }
      if (node_id.parent_message_id ==
          chunk_encoding_internal::MessageId::kNonProto) {
        // `kNonProto` has data buffer.
        const absl::flat_hash_map<NodeId, uint32_t>::const_iterator iter =
            buffer_pos.find(
                NodeId(chunk_encoding_internal::MessageId::kNonProto, 0));
        ABSL_DCHECK(iter != buffer_pos.end())
            << "Buffer of non-proto records not found";
        buffer_index_to_write.push_back(iter->second);
      } else {
        ABSL_DCHECK_EQ(node_id.parent_message_id,
                       chunk_encoding_internal::MessageId::kStartOfMessage)
            << "Unexpected message ID with no tag";
      }
    }
    if (tags_list_[state_info.etag_index].base != kInvalidPos) {
      // Signal implicit transition by adding `state_machine.size()`.
      base_to_write.push_back(
          tags_list_[state_info.etag_index].base +
          (tags_list_[state_info.etag_index].dest_info.size() == 1
               ? IntCast<uint32_t>(state_machine.size())
               : uint32_t{0}));
    } else {
      // If there is no outgoing transition from this state, just output zero.
      base_to_write.push_back(0);
    }
  }
  for (const uint32_t value : base_to_write) {
    if (ABSL_PREDICT_FALSE(!WriteVarint32(value, header_writer))) {
      return Fail(header_writer.status());
    }
  }
  if (ABSL_PREDICT_FALSE(!header_writer.Write(std::move(subtype_to_write)))) {
    return Fail(header_writer.status());
  }
  for (const uint32_t value : buffer_index_to_write) {
    if (ABSL_PREDICT_FALSE(!WriteVarint32(value, header_writer))) {
      return Fail(header_writer.status());
    }
  }

  // Find the smallest index that has first tag.
  // Note: `encoded_tags_` is stored in reverse order so we look for the last
  // element of `encoded_tags_`.
  uint32_t first_tag_pos = 0;
  if (!encoded_tags_.empty()) {
    while (state_machine[first_tag_pos].etag_index != encoded_tags_.back()) {
      ++first_tag_pos;
    }
  }
  if (ABSL_PREDICT_FALSE(!WriteVarint32(first_tag_pos, header_writer))) {
    return Fail(header_writer.status());
  }

  chunk_encoding_internal::Compressor transitions_compressor(
      compressor_options_,
      chunk_encoding_internal::Compressor::TuningOptions()
          .set_recycling_pool_options(recycling_pool_options_));
  if (ABSL_PREDICT_FALSE(!WriteTransitions(max_transition, state_machine,
                                           transitions_compressor.writer()))) {
    return false;
  }
  ClearEncodedTags(encoded_tags_);
  if (ABSL_PREDICT_FALSE(!transitions_compressor.EncodeAndClose(data_writer))) {
    return Fail(transitions_compressor.status());
  }
  return true;
}

inline bool TransposeEncoder::WriteTransitions(
    uint32_t max_transition, absl::Span<const StateInfo> state_machine,
    Writer& transitions_writer) {
  if (encoded_tags_.empty()) return true;
  uint32_t prev_etag = encoded_tags_.back();
  uint32_t current_base = tags_list_[prev_etag].base;
  // Assuming an approximately balanced tree of `kNoOp` nodes covering
  // transitions from the given node in the state machine, the maximum number of
  // bytes needed to encode one transition should be the depth of the tree, i.e.
  // `O(log_max_transition(state_machine_size))`. We allocate buffer of size
  // `kWriteBufSize` to store the entire encoded transition.
  // For experiments with low `max_transition` we use much larger buffer then
  // needed for optimal `max_transition == 63`.
  constexpr size_t kWriteBufSize = 32;
  uint8_t write[kWriteBufSize];
  std::optional<uint8_t> last_transition;
  // Go through all transitions and encode them.
  for (uint32_t i = IntCast<uint32_t>(encoded_tags_.size() - 1); i > 0; --i) {
    // There are multiple options how transition may be encoded:
    // 1. Transition is common and it's in the private list for the previous
    //    node.
    // 2. Transition is common and is served from public list. This can have two
    //    forms:
    //      a) Previous node has no private list so we simply serve the
    //         transition using the public node list.
    //      b) Node has private list so we first make a `kNoOp` transition to
    //         the public list and then continue as above.
    uint32_t tag = encoded_tags_[i - 1];
    // Check whether this is implicit transition.
    if (tags_list_[prev_etag].dest_info.size() != 1) {
      // Position in the private list.
      uint32_t pos = tags_list_[prev_etag].dest_info[tag].pos;
      if (pos == kInvalidPos) {
        // `pos` is not in the private list, go to `public_list_noop_pos` if
        // available.
        // Otherwise base is already in the public list (option 2a).
        pos = tags_list_[prev_etag].public_list_noop_pos;
        if (pos != kInvalidPos) {
          // Option 2b.
          const uint32_t orig_pos = pos;
          size_t write_start = kWriteBufSize;
          // Encode transition from `current_base` to `public_list_noop_pos`
          // which is a `kNoOp` that would lead us to the public list.
          while (current_base > pos || pos - current_base > max_transition) {
            // While desired pos is not reachable using one transition, move to
            // `canonical_source`.
            const uint32_t cs = state_machine[pos].canonical_source;
            ABSL_DCHECK_LT(cs, state_machine.size())
                << "Canonical source out of range: " << pos;
            ABSL_DCHECK_LE(state_machine[cs].base, pos)
                << "Position unreachable from its base: " << pos;
            ABSL_DCHECK_LE(pos - state_machine[cs].base, max_transition)
                << "Position unreachable from its base: " << pos;
            ABSL_DCHECK_NE(write_start, 0u) << "Write buffer overflow";
            write[--write_start] =
                IntCast<uint8_t>(pos - state_machine[cs].base);
            pos = cs;
          }
          ABSL_DCHECK_NE(write_start, 0u) << "Write buffer overflow";
          write[--write_start] = IntCast<uint8_t>(pos - current_base);

          for (size_t j = write_start; j < kWriteBufSize; ++j) {
            if (write[j] == 0 && last_transition != std::nullopt &&
                (*last_transition & 3) < 3) {
              ++*last_transition;
            } else {
              if (last_transition != std::nullopt) {
                if (ABSL_PREDICT_FALSE(
                        !transitions_writer.WriteByte(*last_transition))) {
                  return Fail(transitions_writer.status());
                }
              }
              last_transition = IntCast<uint8_t>(write[j] << 2);
            }
          }
          // `current_base` is the base of the `kNoOp` that we reached using the
          // transitions so far.
          current_base = state_machine[orig_pos].base;
        }
        // `pos` becomes the position of the state in the public list.
        pos = tags_list_[tag].state_machine_pos;
      }
      ABSL_DCHECK_NE(current_base, kInvalidPos)
          << "No outgoing transition from current base";
      ABSL_DCHECK_LT(pos, state_machine.size()) << "Position out of range";
      size_t write_start = kWriteBufSize;
      // Encode transition from `current_base` to `pos`.
      while (current_base > pos || pos - current_base > max_transition) {
        // While desired pos is not reachable using one transition, move to
        // `canonical_source`.
        const uint32_t cs = state_machine[pos].canonical_source;
        ABSL_DCHECK_LT(cs, state_machine.size())
            << "Canonical source out of range: " << pos;
        ABSL_DCHECK_LE(state_machine[cs].base, pos)
            << "Position unreachable from its base: " << pos;
        ABSL_DCHECK_LE(pos - state_machine[cs].base, max_transition)
            << "Position unreachable from its base: " << pos;
        ABSL_DCHECK_NE(write_start, 0u) << "Write buffer overflow";
        write[--write_start] = IntCast<uint8_t>(pos - state_machine[cs].base);
        pos = cs;
      }
      ABSL_DCHECK_NE(write_start, 0u) << "Write buffer overflow";
      write[--write_start] = IntCast<uint8_t>(pos - current_base);
      for (size_t j = write_start; j < kWriteBufSize; ++j) {
        if (write[j] == 0 && last_transition != std::nullopt &&
            (*last_transition & 3) < 3) {
          ++*last_transition;
        } else {
          if (last_transition != std::nullopt) {
            if (ABSL_PREDICT_FALSE(
                    !transitions_writer.WriteByte(*last_transition))) {
              return Fail(transitions_writer.status());
            }
          }
          last_transition = IntCast<uint8_t>(write[j] << 2);
        }
      }
    } else {
      ABSL_DCHECK_EQ(state_machine[tags_list_[prev_etag].base].etag_index, tag)
          << "Implicit transition goes to a wrong tag";
    }
    prev_etag = tag;
    current_base = tags_list_[prev_etag].base;
  }
  if (last_transition != std::nullopt) {
    if (ABSL_PREDICT_FALSE(!transitions_writer.WriteByte(*last_transition))) {
      return Fail(transitions_writer.status());
    }
  }
  return true;
}

inline void TransposeEncoder::CollectTransitionStatistics() {
  // Go through all the transitions from back to front and collect transition
  // distribution statistics.
  uint32_t prev_pos = encoded_tags_.back();
  for (size_t i = encoded_tags_.size() - 1; i > 0; --i) {
    const uint32_t pos = encoded_tags_[i - 1];
    ++tags_list_[prev_pos].dest_info[pos].num_transitions;
    ++tags_list_[pos].num_incoming_transitions;
    prev_pos = pos;
  }

  if (tags_list_[encoded_tags_.back()].num_incoming_transitions == 0) {
    // This guarantees that the initial state is created even if it has no other
    // incoming transition.
    tags_list_[encoded_tags_.back()].num_incoming_transitions = 1;
  }
}

inline void TransposeEncoder::ComputeBaseIndices(
    uint32_t max_transition, uint32_t public_list_base,
    absl::Span<const std::pair<uint32_t, uint32_t>> public_list_noops,
    std::vector<StateInfo>& state_machine) {
  // The related transitions reach a state in the public list so the valid
  // approach would be to simply set all of these to `public_list_base`.
  // However, we observe that most of the tags only target few destinations so
  // we can do better if we find the base that is closer to reachable states.
  //
  // We do this by computing `base` of the block that can reach all required
  // destination and `min_pos` of the state that is used in any such transition.

  // Compute `base` indices for `kNoOp` states.
  for (const std::pair<uint32_t, uint32_t>& tag_index_and_state_index :
       public_list_noops) {
    // Start of block that can reach all required destinations.
    uint32_t base = kInvalidPos;
    // Smallest position of node used in transition.
    uint32_t min_pos = kInvalidPos;
    for (const std::pair<const uint32_t, DestInfo>& dest_info :
         tags_list_[tag_index_and_state_index.first].dest_info) {
      uint32_t pos = dest_info.second.pos;
      if (pos != kInvalidPos) {
        // This tag has a node in the private list.
        continue;
      }
      // Position of the state that we need to reach.
      pos = tags_list_[dest_info.first].state_machine_pos;
      ABSL_DCHECK_NE(pos, kInvalidPos) << "Invalid position";
      // Assuming we processed some states already and `base` is already set to
      // non-`kInvalidPos` we find the base of the block that is the common
      // ancestor for both `pos` and current `base`.
      // If `base <= pos && pos - base <= max_transition` then `pos` can
      // be encoded from `base` using one byte and `base` starts the block we
      // are looking for. If this is not the case then either:
      //  - `base > pos` and `pos` is reachable from one of the common ancestor
      //    blocks of `base` and `pos`. In that case we move `base` to the
      //    parent block of `base`.
      //  - `pos - base > max_transition` and to reach `pos` we need more than
      //    one transition. In that case we ensure the reachability of `pos` by
      //    ensuring reachability of its `canonical_source` which belongs to the
      //    parent block of `pos`.
      // Note: We assume that transitions in the public list always go from
      // lower to higher indices. This is ensured by the public list generation
      // code.
      // Note: If `base` is `kInvalidPos`, the condition `base > pos` is true
      // and we handle the first state in there.
      while (base > pos || pos - base > max_transition) {
        if (base > pos) {
          // `cs` is the `canonical_source` that leads to the block we are
          // looking for.
          uint32_t cs;
          if (base == kInvalidPos) {
            // `base` not initialized yet. We'll use canonical_source of `pos`.
            cs = state_machine[pos].canonical_source;
          } else {
            // Set `cs` to the `kNoOp` that leads to `base`.
            cs = state_machine[base].canonical_source;
            // If `cs` is `kInvalidPos` then `base` was already in the first
            // block. But then `base > pos` can't be true.
            ABSL_DCHECK_NE(cs, kInvalidPos) << "Unreachable base: " << base;
            // Transitions to previously added states will use `cs` so we update
            // `min_pos`.
            min_pos = UnsignedMin(min_pos, cs);
            // To find `base` the block that contains `cs` we move one level
            // above.
            cs = state_machine[cs].canonical_source;
          }
          if (cs == kInvalidPos) {
            // No `canonical_source` means `base` is in the first block.
            base = public_list_base;
          } else {
            // Otherwise it's the base of the current `cs`.
            base = state_machine[cs].base;
          }
        } else {
          // Update `pos` to `canonical_source` of `pos`.
          const uint32_t cs = state_machine[pos].canonical_source;
          ABSL_DCHECK_LT(cs, state_machine.size())
              << "Canonical source out of range: " << pos;
          ABSL_DCHECK_LE(state_machine[cs].base, pos)
              << "Position unreachable from its base: " << pos;
          ABSL_DCHECK_LE(pos - state_machine[cs].base, max_transition)
              << "Position unreachable from its base: " << pos;
          pos = cs;
        }
      }
      min_pos = UnsignedMin(min_pos, pos);
    }
    ABSL_DCHECK_NE(min_pos, kInvalidPos)
        << "No outgoing transition from a public NoOp";
    state_machine[tag_index_and_state_index.second].base = min_pos;
  }

  // The same as above for tags without private list.
  for (EncodedTagInfo& tag : tags_list_) {
    if (tag.base != kInvalidPos) {
      // Skip tags with private list.
      continue;
    }
    uint32_t base = kInvalidPos;
    uint32_t min_pos = kInvalidPos;
    for (const std::pair<const uint32_t, DestInfo>& dest_info : tag.dest_info) {
      uint32_t pos = dest_info.second.pos;
      if (pos != kInvalidPos) {
        // Skip destinations in the private list.
        continue;
      }
      pos = tags_list_[dest_info.first].state_machine_pos;
      ABSL_DCHECK_NE(pos, kInvalidPos) << "Invalid position";
      while (base > pos || pos - base > max_transition) {
        if (base > pos) {
          uint32_t cs;
          if (base == kInvalidPos) {
            cs = state_machine[pos].canonical_source;
          } else {
            cs = state_machine[base].canonical_source;
            ABSL_DCHECK_NE(cs, kInvalidPos) << "Unreachable base: " << base;
            min_pos = UnsignedMin(min_pos, cs);
            cs = state_machine[cs].canonical_source;
          }
          if (cs == kInvalidPos) {
            base = public_list_base;
          } else {
            base = state_machine[cs].base;
          }
        } else {
          const uint32_t cs = state_machine[pos].canonical_source;
          ABSL_DCHECK_LT(cs, state_machine.size())
              << "Canonical source out of range: " << pos;
          ABSL_DCHECK_LE(state_machine[cs].base, pos)
              << "Position unreachable from its base: " << pos;
          ABSL_DCHECK_LE(pos - state_machine[cs].base, max_transition)
              << "Position unreachable from its base: " << pos;
          pos = cs;
        }
      }
      min_pos = UnsignedMin(min_pos, pos);
    }
    if (min_pos != kInvalidPos) tag.base = min_pos;
  }
}

inline std::vector<TransposeEncoder::StateInfo>
TransposeEncoder::CreateStateMachine(uint32_t max_transition,
                                     uint32_t min_count_for_state) {
  std::vector<StateInfo> state_machine;
  if (encoded_tags_.empty()) {
    state_machine.emplace_back(kInvalidPos, 0);
    return state_machine;
  }

  CollectTransitionStatistics();

  // Go through all the tag infos and update transitions that will be included
  // in the private list for the node.
  constexpr uint32_t kInListPos = 0;
  for (EncodedTagInfo& tag_info : tags_list_) {
    for (std::pair<const uint32_t, DestInfo>& dest_and_count :
         tag_info.dest_info) {
      if (dest_and_count.second.num_transitions >= min_count_for_state) {
        // Subtract transitions so we have the right estimate of the remaining
        // transitions into each node.
        tags_list_[dest_and_count.first].num_incoming_transitions -=
            dest_and_count.second.num_transitions;
        // Mark transition to be included in list.
        dest_and_count.second.pos = kInListPos;
      }
    }
  }

  // Priority_queue to order nodes by transition count.
  std::priority_queue<PriorityQueueEntry> tag_priority;
  // Pair of `(tag_index, noop_position)` where `noop_position` is the index of
  // the `kNoOp` state created for this tag that has base index in the public
  // node list.
  std::vector<std::pair<uint32_t, uint32_t>> public_list_noops;
  // Helper vector to track the base index for `kNoOp` nodes added in the loop
  // below.
  std::vector<uint32_t> noop_base;
  // Create private lists of states for all nodes that have one.
  // After this loop:
  //  - `state_machine` will contain states of created private lists.
  //  - `base` in `tags_list_` will be set for tags with private list.
  //  - `dest_info` in `tags_list_` will have `pos != kInvalidPos` for those
  //    nodes that already have state.
  //  - `public_list_noops` will have a record for all `kNoOp` states reaching
  //    public list.
  for (uint32_t tag_id = 0; tag_id < tags_list_.size(); ++tag_id) {
    EncodedTagInfo& tag_info = tags_list_[tag_id];
    const uint32_t sz = IntCast<uint32_t>(tag_info.dest_info.size());
    // If we exclude just one state we add it instead of creating the `kNoOp`
    // state.
    PriorityQueueEntry excluded_state;
    // Number of transitions into public list states.
    uint32_t num_excluded_transitions = 0;
    for (const std::pair<const uint32_t, DestInfo>& dest_info :
         tag_info.dest_info) {
      // If destination was marked as `kInListPos` or all transitions into it go
      // from this node.
      if (dest_info.second.pos == kInListPos ||
          dest_info.second.num_transitions ==
              tags_list_[dest_info.first].num_incoming_transitions) {
        if (dest_info.second.pos != kInListPos) {
          // Not yet subtracted.
          tags_list_[dest_info.first].num_incoming_transitions -=
              dest_info.second.num_transitions;
        }
        // Add to the priority queue.
        tag_priority.emplace(dest_info.first, dest_info.second.num_transitions);
      } else {
        num_excluded_transitions += dest_info.second.num_transitions;
        excluded_state = PriorityQueueEntry(dest_info.first,
                                            dest_info.second.num_transitions);
      }
    }
    uint32_t num_states = IntCast<uint32_t>(tag_priority.size());
    if (num_states == 0) {
      // No private list for this tag.
      continue;
    }
    if (num_states + 1 == sz) {
      // If only one state would go to the public list, just add it.
      ++num_states;
      tag_priority.push(excluded_state);
      tags_list_[excluded_state.dest_index].num_incoming_transitions -=
          excluded_state.num_transitions;
    }
    if (num_states != sz) {
      // If not all nodes are in the private list, we'll need `kNoOp` into the
      // public list.
      tag_priority.emplace(kInvalidPos, num_excluded_transitions);
      ++num_states;
    }
    // Update `base` for this tag.
    tag_info.base = IntCast<uint32_t>(state_machine.size());
    // Number of `kNoOp` nodes for transitions that can't be encoded using one
    // byte.
    const uint32_t noop_nodes = num_states <= max_transition + 1
                                    ? uint32_t{0}
                                    : (num_states - 2) / max_transition;
    num_states += noop_nodes;
    // We create states back to front. After loop below there will be
    // `state_machine.size() + num_states` states.
    uint32_t prev_state = IntCast<uint32_t>(state_machine.size()) + num_states;
    state_machine.resize(prev_state);
    // States are created in blocks. All blocks except the last one have
    // `max_transition + 1` states. `block_size` is initialized to the size of
    // the last block.
    uint32_t block_size = (num_states - 1) % (max_transition + 1) + 1;
    noop_base.clear();
    for (;;) {
      // Sum of all `num_transitions` into this block. It will be used as the
      // weight of the `kNoOp` created for this block.
      uint32_t total_block_nodes_weight = 0;
      for (uint32_t i = 0; i < block_size; ++i) {
        ABSL_DCHECK(!tag_priority.empty()) << "No remaining nodes";
        total_block_nodes_weight += tag_priority.top().num_transitions;
        const uint32_t node_index = tag_priority.top().dest_index;
        if (node_index == kInvalidPos) {
          // `kNoOp` that goes to the public list.
          state_machine[--prev_state] = StateInfo(kInvalidPos, kInvalidPos);
          tag_info.public_list_noop_pos = prev_state;
          public_list_noops.emplace_back(tag_id, prev_state);
        } else if (node_index >= tags_list_.size()) {
          // `kNoOp` that goes to private list.
          const uint32_t base = noop_base[node_index - tags_list_.size()];
          state_machine[--prev_state] = StateInfo(kInvalidPos, base);
          // Update canonical source for block that this node serves.
          for (uint32_t j = 0; j <= max_transition; ++j) {
            if (j + base >= state_machine.size()) break;
            state_machine[j + base].canonical_source = prev_state;
          }
        } else {
          // Regular state.
          state_machine[--prev_state] = StateInfo(node_index, kInvalidPos);
          tag_info.dest_info[node_index].pos = prev_state;
        }
        tag_priority.pop();
      }
      if (tag_priority.empty()) break;
      // Add new `kNoOp` node into `tag_priority` to serve the block that was
      // just created. Use position greater than `tags_list_.size()` to
      // distinguish it from both regular state and `public_list_noop`.
      tag_priority.emplace(tags_list_.size() + noop_base.size(),
                           total_block_nodes_weight);
      // Set the base to the start of the block.
      noop_base.push_back(prev_state);
      // All remaining blocks are `max_transition + 1` states long.
      block_size = max_transition + 1;
    }
  }

  // Base index of the public state list.
  const uint32_t public_list_base = IntCast<uint32_t>(state_machine.size());

  // Add all tags with non-zero incoming transition count to the priority queue.
  for (uint32_t i = 0; i < tags_list_.size(); ++i) {
    if (tags_list_[i].num_incoming_transitions != 0) {
      tag_priority.emplace(i, tags_list_[i].num_incoming_transitions);
    }
  }

  // Create a public list of states. The loop is similar to the public list
  // creation above.
  // After this loop:
  //  - All states in the state machine are created.
  //  - All tags that have an state in the public list have `state_machine_pos`
  //    set.
  uint32_t num_states = IntCast<uint32_t>(tag_priority.size());
  if (num_states > 0) {
    const uint32_t noop_nodes = num_states <= max_transition + 1
                                    ? uint32_t{0}
                                    : (num_states - 2) / max_transition;
    num_states += noop_nodes;
    // Note: The code that assigns `base` indices to states assumes that all
    // `kNoOp` transitions to the child block increase the state index. This is
    // ensured by creating the blocks in reverse order.
    uint32_t prev_node = IntCast<uint32_t>(state_machine.size()) + num_states;
    state_machine.resize(prev_node);
    uint32_t block_size = (num_states - 1) % (max_transition + 1) + 1;
    noop_base.clear();
    for (;;) {
      uint32_t total_block_nodes_weight = 0;
      for (uint32_t i = 0; i < block_size; ++i) {
        ABSL_DCHECK(!tag_priority.empty()) << "No remaining nodes";
        total_block_nodes_weight += tag_priority.top().num_transitions;
        const uint32_t node_index = tag_priority.top().dest_index;
        if (node_index >= tags_list_.size()) {
          // `kNoOp` state.
          const uint32_t base = noop_base[node_index - tags_list_.size()];
          state_machine[--prev_node] = StateInfo(kInvalidPos, base);
          for (uint32_t j = 0; j <= max_transition; ++j) {
            if (j + base >= state_machine.size()) break;
            state_machine[j + base].canonical_source = prev_node;
          }
        } else {
          // Regular state.
          state_machine[--prev_node] = StateInfo(node_index, kInvalidPos);
          tags_list_[node_index].state_machine_pos = prev_node;
        }
        tag_priority.pop();
      }
      if (tag_priority.empty()) break;
      tag_priority.emplace(tags_list_.size() + noop_base.size(),
                           total_block_nodes_weight);
      noop_base.push_back(prev_node);
      block_size = max_transition + 1;
    }
  }

  // At this point, the only thing missing is the `base` index for tags without
  // a private list and for `kNoOp` nodes that go to public list.
  ComputeBaseIndices(max_transition, public_list_base, public_list_noops,
                     state_machine);

  return state_machine;
}

// Maximum transition number. Transitions are encoded as values in the range
// [0..`kMaxTransition`].
constexpr uint32_t kMaxTransition = 63;
// Minimum number of transitions between nodes A and B for state for node B to
// appear in the private state list for node A.
constexpr uint32_t kMinCountForState = 10;

bool TransposeEncoder::EncodeAndClose(Writer& dest, ChunkType& chunk_type,
                                      uint64_t& num_records,
                                      uint64_t& decoded_data_size) {
  chunk_type = ChunkType::kTransposed;
  return EncodeAndCloseInternal(kMaxTransition, kMinCountForState, dest,
                                num_records, decoded_data_size);
}

bool TransposeEncoder::EncodeAndCloseInternal(uint32_t max_transition,
                                              uint32_t min_count_for_state,
                                              Writer& dest,
                                              uint64_t& num_records,
                                              uint64_t& decoded_data_size) {
  ABSL_DCHECK_LE(max_transition, 63u)
      << "Failed precondition of TransposeEncoder::EncodeAndCloseInternal(): "
         "maximum transition too large to encode";
  if (ABSL_PREDICT_FALSE(!ok())) return false;
  num_records = num_records_;
  decoded_data_size = decoded_data_size_;
  for (const std::pair<const NodeId, MessageNode>& entry : message_nodes_) {
    if (entry.second.writer != nullptr) {
      if (ABSL_PREDICT_FALSE(!entry.second.writer->Close())) {
        return Fail(entry.second.writer->status());
      }
    }
  }
  if (ABSL_PREDICT_FALSE(!nonproto_lengths_writer_.Close())) {
    return Fail(nonproto_lengths_writer_.status());
  }

  if (ABSL_PREDICT_FALSE(!dest.WriteByte(
          static_cast<uint8_t>(compressor_options_.compression_type())))) {
    return Fail(dest.status());
  }

  const std::vector<StateInfo> state_machine =
      CreateStateMachine(max_transition, min_count_for_state);

  ChainWriter<Chain> header_writer;
  ChainWriter<Chain> data_writer;
  if (ABSL_PREDICT_FALSE(!WriteStatesAndData(max_transition, state_machine,
                                             header_writer, data_writer))) {
    return false;
  }
  if (ABSL_PREDICT_FALSE(!header_writer.Close())) {
    return Fail(header_writer.status());
  }
  if (ABSL_PREDICT_FALSE(!data_writer.Close())) {
    return Fail(data_writer.status());
  }

  chunk_encoding_internal::Compressor header_compressor(
      compressor_options_,
      chunk_encoding_internal::Compressor::TuningOptions()
          .set_pledged_size(header_writer.dest().size())
          .set_recycling_pool_options(recycling_pool_options_));
  if (ABSL_PREDICT_FALSE(
          !header_compressor.writer().Write(std::move(header_writer.dest())))) {
    return Fail(header_compressor.writer().status());
  }
  if (ABSL_PREDICT_FALSE(
          !header_compressor.LengthPrefixedEncodeAndClose(dest))) {
    return Fail(header_compressor.status());
  }
  if (ABSL_PREDICT_FALSE(!dest.Write(std::move(data_writer.dest())))) {
    return Fail(dest.status());
  }
  return Close();
}

}  // namespace riegeli
