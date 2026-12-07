load("@rules_cc//cc:defs.bzl", "cc_library")

package(
    default_visibility = ["//visibility:public"],
    features = ["header_modules"],
)

licenses(["notice"])

cc_library(
    name = "bzip2_reader",
    srcs = ["bzip2_reader.cc"],
    hdrs = ["bzip2_reader.h"],
    deps = [
        ":bzip2_error",
        "//riegeli/base:arithmetic",
        "//riegeli/base:dependency",
        "//riegeli/base:initializer",
        "//riegeli/base:object",
        "//riegeli/base:status",
        "//riegeli/bytes:buffer_options",
        "//riegeli/bytes:buffered_reader",
        "//riegeli/bytes:reader",
        "//riegeli/bytes:types",
        "@bzip2//:bz2",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:string_view",
    ],
)

cc_library(
    name = "bzip2_writer",
    srcs = ["bzip2_writer.cc"],
    hdrs = ["bzip2_writer.h"],
    deps = [
        ":bzip2_error",
        "//riegeli/base:arithmetic",
        "//riegeli/base:dependency",
        "//riegeli/base:initializer",
        "//riegeli/base:object",
        "//riegeli/base:status",
        "//riegeli/bytes:buffer_options",
        "//riegeli/bytes:buffered_writer",
        "//riegeli/bytes:types",
        "//riegeli/bytes:writer",
        "@bzip2//:bz2",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/log:absl_check",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:string_view",
    ],
)

cc_library(
    name = "bzip2_error",
    srcs = ["bzip2_error.cc"],
    hdrs = ["bzip2_error.h"],
    visibility = ["//visibility:private"],
    deps = [
        "@bzip2//:bz2",
        "@com_google_absl//absl/base:core_headers",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:string_view",
    ],
)
