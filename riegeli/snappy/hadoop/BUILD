load("@rules_cc//cc:defs.bzl", "cc_library")

package(
    default_visibility = ["//visibility:public"],
    features = ["header_modules"],
)

licenses(["notice"])

cc_library(
    name = "hadoop_snappy_reader",
    srcs = ["hadoop_snappy_reader.cc"],
    hdrs = ["hadoop_snappy_reader.h"],
    deps = [
        "//riegeli/base:arithmetic",
        "//riegeli/base:buffer",
        "//riegeli/base:dependency",
        "//riegeli/base:initializer",
        "//riegeli/base:object",
        "//riegeli/base:status",
        "//riegeli/bytes:pullable_reader",
        "//riegeli/bytes:reader",
        "//riegeli/bytes:types",
        "//riegeli/endian:endian_reading",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:string_view",
        "@snappy",
    ],
)

cc_library(
    name = "hadoop_snappy_writer",
    srcs = ["hadoop_snappy_writer.cc"],
    hdrs = ["hadoop_snappy_writer.h"],
    deps = [
        ":hadoop_snappy_reader",
        "//riegeli/base:arithmetic",
        "//riegeli/base:buffer",
        "//riegeli/base:dependency",
        "//riegeli/base:initializer",
        "//riegeli/base:object",
        "//riegeli/base:status",
        "//riegeli/bytes:buffer_options",
        "//riegeli/bytes:pushable_writer",
        "//riegeli/bytes:reader",
        "//riegeli/bytes:types",
        "//riegeli/bytes:writer",
        "//riegeli/endian:endian_writing",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@snappy",
    ],
)
