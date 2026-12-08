load("@rules_cc//cc:defs.bzl", "cc_library")

package(
    default_visibility = ["//visibility:public"],
    features = ["header_modules"],
)

licenses(["notice"])

cc_library(
    name = "parse_message",
    srcs = ["parse_message.cc"],
    hdrs = ["parse_message.h"],
    deps = [
        ":cord_iterator_span",
        "//riegeli/base:arithmetic",
        "//riegeli/base:chain",
        "//riegeli/base:dependency",
        "//riegeli/bytes:chain_reader",
        "//riegeli/bytes:cord_reader",
        "//riegeli/bytes:limiting_reader",
        "//riegeli/bytes:reader",
        "//riegeli/bytes:types",
        "//riegeli/varint:varint_reading",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/log:die_if_null",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:cord",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_protobuf//:protobuf_lite",
    ],
)

cc_library(
    name = "serialize_message",
    srcs = ["serialize_message.cc"],
    hdrs = ["serialize_message.h"],
    deps = [
        "//riegeli/base:arithmetic",
        "//riegeli/base:chain",
        "//riegeli/base:compact_string",
        "//riegeli/base:dependency",
        "//riegeli/base:string_utils",
        "//riegeli/bytes:array_writer",
        "//riegeli/bytes:backward_writer",
        "//riegeli/bytes:chain_writer",
        "//riegeli/bytes:cord_writer",
        "//riegeli/bytes:types",
        "//riegeli/bytes:writer",
        "//riegeli/varint:varint_writing",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/log:die_if_null",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:cord",
        "@com_google_absl//absl/types:span",
        "@com_google_protobuf//:protobuf_lite",
    ],
)

cc_library(
    name = "text_parse_message",
    srcs = ["text_parse_message.cc"],
    hdrs = ["text_parse_message.h"],
    deps = [
        ":parse_message",
        "//riegeli/base:chain",
        "//riegeli/base:dependency",
        "//riegeli/bytes:chain_reader",
        "//riegeli/bytes:cord_reader",
        "//riegeli/bytes:reader",
        "//riegeli/bytes:string_reader",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:cord",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_protobuf//:protobuf",
    ],
)

cc_library(
    name = "text_print_message",
    srcs = ["text_print_message.cc"],
    hdrs = ["text_print_message.h"],
    deps = [
        ":serialize_message",
        "//riegeli/base:chain",
        "//riegeli/base:dependency",
        "//riegeli/bytes:chain_writer",
        "//riegeli/bytes:cord_writer",
        "//riegeli/bytes:string_writer",
        "//riegeli/bytes:writer",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings:cord",
        "@com_google_protobuf//:protobuf",
    ],
)

# TODO: Move to riegeli/chunk_encoding.
cc_library(
    name = "message_wire_format",
    hdrs = ["message_wire_format.h"],
    visibility = ["//riegeli:__subpackages__"],
)

# TODO: Eliminate.
cc_library(
    name = "cord_iterator_span",
    srcs = ["cord_iterator_span.cc"],
    hdrs = ["cord_iterator_span.h"],
    visibility = ["//riegeli:__subpackages__"],
    deps = [
        "//riegeli/base:arithmetic",
        "//riegeli/base:dependency",
        "//riegeli/base:string_utils",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/strings:cord",
        "@com_google_absl//absl/strings:resize_and_overwrite",
        "@com_google_absl//absl/strings:string_view",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "map_entry_field",
    hdrs = ["map_entry_field.h"],
    visibility = ["//riegeli:__subpackages__"],
    deps = ["@com_google_absl//absl/base:nullability"],
)

cc_library(
    name = "serialized_message_reader_internal",
    srcs = ["serialized_message_reader.cc"],
    hdrs = ["serialized_message_reader_internal.h"],
    visibility = ["//visibility:private"],
    deps = [
        ":cord_iterator_span",
        ":message_wire_format",
        "//riegeli/base:status",
        "//riegeli/bytes:limiting_reader",
        "//riegeli/bytes:reader",
        "//riegeli/bytes:types",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:cord",
        "@com_google_absl//absl/strings:string_view",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "serialized_message_reader",
    srcs = ["field_handlers.cc"],
    hdrs = [
        "field_handlers.h",
        "serialized_message_reader.h",
    ],
    deps = [
        ":cord_iterator_span",
        ":message_wire_format",
        ":serialized_message_reader_internal",
        "//riegeli/base:arithmetic",
        "//riegeli/base:chain",
        "//riegeli/base:dependency",
        "//riegeli/base:initializer",
        "//riegeli/base:reset",
        "//riegeli/base:type_traits",
        "//riegeli/bytes:chain_reader",
        "//riegeli/bytes:cord_reader",
        "//riegeli/bytes:limiting_reader",
        "//riegeli/bytes:reader",
        "//riegeli/bytes:string_reader",
        "//riegeli/bytes:types",
        "//riegeli/endian:endian_reading",
        "//riegeli/varint:varint_reading",
        "@com_google_absl//absl/base",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings:cord",
        "@com_google_absl//absl/strings:string_view",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "context_projection",
    hdrs = ["context_projection.h"],
    visibility = ["//riegeli:__subpackages__"],
    deps = [
        ":cord_iterator_span",
        ":serialized_message_reader_internal",
        "//riegeli/bytes:limiting_reader",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings:string_view",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "fields_found",
    hdrs = ["fields_found.h"],
    deps = [
        ":cord_iterator_span",
        ":serialized_message_reader",
        ":serialized_message_reader_internal",
        "//riegeli/bytes:limiting_reader",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings:string_view",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "dynamic_field_handler",
    hdrs = ["dynamic_field_handler.h"],
    visibility = ["//riegeli:__subpackages__"],
    deps = [
        ":cord_iterator_span",
        ":serialized_message_reader",
        ":serialized_message_reader_internal",
        "//riegeli/bytes:limiting_reader",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings:string_view",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "hybrid_direct_map",
    srcs = ["hybrid_direct_internal.h"],
    hdrs = ["hybrid_direct_map.h"],
    visibility = ["//riegeli:__subpackages__"],
    deps = [
        "//riegeli/base:arithmetic",
        "//riegeli/base:compare",
        "//riegeli/base:initializer",
        "//riegeli/base:iterable",
        "//riegeli/base:type_traits",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/container:flat_hash_map",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/log:absl_log",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "field_handler_map",
    hdrs = ["field_handler_map.h"],
    visibility = ["//riegeli:__subpackages__"],
    deps = [
        ":cord_iterator_span",
        ":hybrid_direct_map",
        ":serialized_message_reader",
        ":serialized_message_reader_internal",
        "//riegeli/base:arithmetic",
        "//riegeli/base:initializer",
        "//riegeli/bytes:limiting_reader",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/container:flat_hash_map",
        "@com_google_absl//absl/functional:any_invocable",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings:string_view",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "field_skipper",
    hdrs = ["field_skipper.h"],
    deps = [
        ":cord_iterator_span",
        ":message_wire_format",
        ":serialized_message_reader",
        "//riegeli/bytes:limiting_reader",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings:string_view",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "field_copier",
    hdrs = ["field_copier.h"],
    visibility = ["//riegeli:__subpackages__"],
    deps = [
        ":cord_iterator_span",
        ":message_wire_format",
        ":serialized_message_reader",
        ":serialized_message_writer",
        "//riegeli/bytes:limiting_reader",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings:string_view",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "serialized_message_writer",
    srcs = ["serialized_message_writer.cc"],
    hdrs = ["serialized_message_writer.h"],
    visibility = ["//riegeli:__subpackages__"],
    deps = [
        ":cord_iterator_span",
        ":message_wire_format",
        ":serialize_message",
        "//riegeli/base:any",
        "//riegeli/base:arithmetic",
        "//riegeli/base:constexpr",
        "//riegeli/bytes:cord_writer",
        "//riegeli/bytes:limiting_reader",
        "//riegeli/bytes:null_writer",
        "//riegeli/bytes:read_all",
        "//riegeli/bytes:reader",
        "//riegeli/bytes:stringify",
        "//riegeli/bytes:types",
        "//riegeli/bytes:writer",
        "//riegeli/endian:endian_writing",
        "//riegeli/varint:varint_writing",
        "@com_google_absl//absl/base",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:cord",
        "@com_google_protobuf//:protobuf_lite",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "serialized_message_backward_writer",
    srcs = ["serialized_message_backward_writer.cc"],
    hdrs = ["serialized_message_backward_writer.h"],
    visibility = ["//riegeli:__subpackages__"],
    deps = [
        ":cord_iterator_span",
        ":message_wire_format",
        ":serialize_message",
        "//riegeli/base:any",
        "//riegeli/base:arithmetic",
        "//riegeli/bytes:backward_writer",
        "//riegeli/bytes:copy_all",
        "//riegeli/bytes:limiting_reader",
        "//riegeli/bytes:reader",
        "//riegeli/bytes:stringify",
        "//riegeli/bytes:types",
        "//riegeli/endian:endian_writing",
        "//riegeli/varint:varint_writing",
        "@com_google_absl//absl/base",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_protobuf//:protobuf_lite",
    ],
)

# TODO: Eliminate.
cc_library(
    name = "serialized_message_assembler",
    srcs = ["serialized_message_assembler.cc"],
    hdrs = ["serialized_message_assembler.h"],
    visibility = ["//riegeli:__subpackages__"],
    deps = [
        ":cord_iterator_span",
        ":field_copier",
        ":field_handler_map",
        ":serialized_message_reader",
        ":serialized_message_writer",
        "//riegeli/base:arithmetic",
        "//riegeli/base:chain",
        "//riegeli/base:dependency",
        "//riegeli/base:reset",
        "//riegeli/bytes:chain_writer",
        "//riegeli/bytes:cord_writer",
        "//riegeli/bytes:limiting_reader",
        "//riegeli/bytes:reader",
        "//riegeli/bytes:string_writer",
        "//riegeli/bytes:writer",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/base:nullability",
        "@com_google_absl//absl/container:inlined_vector",
        "@com_google_absl//absl/container:linked_hash_map",
        "@com_google_absl//absl/functional:any_invocable",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings:cord",
        "@com_google_absl//absl/strings:string_view",
        "@com_google_absl//absl/types:span",
    ],
)
