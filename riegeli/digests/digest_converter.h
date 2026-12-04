// Copyright 2024 Google LLC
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

#ifndef RIEGELI_DIGESTS_DIGEST_CONVERTER_H_
#define RIEGELI_DIGESTS_DIGEST_CONVERTER_H_

#include <stddef.h>
#include <stdint.h>

#include <array>
#include <cstring>
#include <string>
#include <type_traits>
#include <utility>

#include "absl/meta/type_traits.h"
#include "absl/numeric/int128.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "riegeli/base/null_safe_memcpy.h"
#include "riegeli/endian/endian_reading.h"
#include "riegeli/endian/endian_writing.h"

namespace riegeli {

// `DigestConverterImpl<From, To>::Convert(From)` specifies how to convert a
// digest to another supported type. `From` and `To` are cv-unqualified
// non-reference types.
//
// This template is specialized but does not have a primary definition.
template <typename From, typename To, typename Enable = void>
struct DigestConverterImpl;

// `HasDigestConverterImpl<From, To>::value` is `true` when
// `DigestConverterImpl<From, To>` is defined.

template <typename From, typename To, typename Enable = void>
struct HasDigestConverterImpl : std::false_type {};

template <typename From, typename To>
struct HasDigestConverterImpl<
    From, To,
    std::void_t<decltype(DigestConverterImpl<From, To>::Convert(
        std::declval<From>()))>> : std::true_type {};

namespace digest_converter_internal {

template <typename T>
struct IsScalarUnsignedInt
    : std::disjunction<std::is_same<T, uint8_t>, std::is_same<T, uint16_t>,
                       std::is_same<T, uint32_t>, std::is_same<T, uint64_t>,
                       std::is_same<T, absl::uint128>> {};

// `FixedWidthDigestTraits<T>` is defined for `uint{8,16,32,64}_t`,
// `absl::uint128`, `std::array<Elem, size>` of those types in Big Endian
// element order, and `std::array<char, size>`.
template <typename T, typename Enable = void>
struct FixedWidthDigestTraits {};

template <typename T>
struct FixedWidthDigestTraits<T,
                              std::enable_if_t<IsScalarUnsignedInt<T>::value>> {
  static constexpr size_t kSize = sizeof(T);

  static void WriteBigEndian(T value, char* dest) {
    riegeli::WriteBigEndian<T>(value, dest);
  }

  static T ReadBigEndian(const char* src) {
    return riegeli::ReadBigEndian<T>(src);
  }
};

template <typename Elem, size_t size>
struct FixedWidthDigestTraits<
    std::array<Elem, size>,
    std::enable_if_t<IsScalarUnsignedInt<Elem>::value>> {
  static constexpr size_t kSize = size * sizeof(Elem);

  static void WriteBigEndian(const std::array<Elem, size>& value, char* dest) {
    riegeli::WriteBigEndians<Elem>(absl::MakeConstSpan(value.data(), size),
                                   dest);
  }

  static std::array<Elem, size> ReadBigEndian(const char* src) {
    std::array<Elem, size> result;
    riegeli::ReadBigEndians<Elem>(src, absl::MakeSpan(result.data(), size));
    return result;
  }
};

template <size_t size>
struct FixedWidthDigestTraits<std::array<char, size>> {
  static constexpr size_t kSize = size;

  static void WriteBigEndian(const std::array<char, size>& value, char* dest) {
    riegeli::null_safe_memcpy(dest, value.data(), size);
  }

  static std::array<char, size> ReadBigEndian(const char* src) {
    std::array<char, size> result;
    riegeli::null_safe_memcpy(result.data(), src, size);
    return result;
  }
};

template <typename T, typename Enable = void>
struct IsFixedWidthDigest : std::false_type {};

template <typename T>
struct IsFixedWidthDigest<
    T, std::void_t<decltype(FixedWidthDigestTraits<T>::kSize)>>
    : std::true_type {};

template <typename From, typename To>
struct FixedWidthDigestFitsIn
    : std::bool_constant<(FixedWidthDigestTraits<From>::kSize <=
                          FixedWidthDigestTraits<To>::kSize)> {};

template <typename From, typename To, typename Enable = void>
struct CanCallDigestConverterImpl : std::false_type {};

template <typename From, typename To>
struct CanCallDigestConverterImpl<
    From, To,
    std::void_t<decltype(DigestConverterImpl<
                         absl::remove_cvref_t<From>,
                         std::remove_cv_t<To>>::Convert(std::declval<From>()))>>
    : std::true_type {};

}  // namespace digest_converter_internal

// Supported `DigestConverterImpl<From, To>` conversions:
//
//  * Identity (`T` -> `T`).
//  * Widening Big Endian conversions across fixed-width types:
//    `uint{8,16,32,64}_t`, `absl::uint128`, `std::array<Elem, size>` of those
//    types (Big Endian element order), and `std::array<char, size>`.
//  * Conversions from fixed-width types above (using Big Endian) and classes
//    implicitly convertible to `absl::string_view` or `absl::Span<const char>`
//    (such as `absl::string_view`, `absl::Span<char>`, and `std::vector<char>`)
//    to `std::string`.

// Identity conversion.
template <typename T>
struct DigestConverterImpl<
    T, T,
    std::enable_if_t<std::disjunction_v<std::is_copy_constructible<T>,
                                        std::is_move_constructible<T>>>> {
  template <typename DependentT = T,
            std::enable_if_t<std::is_copy_constructible_v<DependentT>, int> = 0>
  static T Convert(const T& digest) {
    return digest;
  }
  template <typename DependentT = T,
            std::enable_if_t<std::is_move_constructible_v<DependentT>, int> = 0>
  static T Convert(T&& digest) {
    return std::move(digest);
  }
};

// Widening Big Endian conversions across fixed-width types
// (`uint{8,16,32,64}_t`, `absl::uint128`, `std::array<Elem, size>` of those
// types in Big Endian element order, and `std::array<char, size>`).
template <typename From, typename To>
struct DigestConverterImpl<
    From, To,
    std::enable_if_t<std::conjunction_v<
        std::negation<std::is_same<From, To>>,
        digest_converter_internal::IsFixedWidthDigest<From>,
        digest_converter_internal::IsFixedWidthDigest<To>,
        digest_converter_internal::FixedWidthDigestFitsIn<From, To>>>> {
  static To Convert(const From& digest) {
    if constexpr (digest_converter_internal::IsScalarUnsignedInt<From>::value &&
                  digest_converter_internal::IsScalarUnsignedInt<To>::value) {
      return To{digest};
    } else {
      constexpr size_t kFromSize =
          digest_converter_internal::FixedWidthDigestTraits<From>::kSize;
      constexpr size_t kToSize =
          digest_converter_internal::FixedWidthDigestTraits<To>::kSize;
      std::array<char, kToSize> buffer;
      if constexpr (kFromSize < kToSize) {
        std::memset(buffer.data(), 0, kToSize - kFromSize);
      }
      digest_converter_internal::FixedWidthDigestTraits<From>::WriteBigEndian(
          digest, buffer.data() + (kToSize - kFromSize));
      return digest_converter_internal::FixedWidthDigestTraits<
          To>::ReadBigEndian(buffer.data());
    }
  }
};

// Fixed-width types (`uint{8,16,32,64}_t`, `absl::uint128`,
// `std::array<Elem, size>` of those types in Big Endian element order, and
// `std::array<char, size>`) can be converted to `std::string`, using Big
// Endian.
template <typename From>
struct DigestConverterImpl<
    From, std::string,
    std::enable_if_t<
        digest_converter_internal::IsFixedWidthDigest<From>::value>> {
  static std::string Convert(const From& digest) {
    std::string result(
        digest_converter_internal::FixedWidthDigestTraits<From>::kSize, '\0');
    digest_converter_internal::FixedWidthDigestTraits<From>::WriteBigEndian(
        digest, result.data());
    return result;
  }
};

// Classes implicitly convertible to `absl::string_view` or
// `absl::Span<const char>` (such as `absl::string_view`, `absl::Span<char>`,
// and `std::vector<char>`) can be converted to `std::string`.
template <typename From>
struct DigestConverterImpl<
    From, std::string,
    std::enable_if_t<std::conjunction_v<
        std::negation<std::is_same<From, std::string>>,
        std::negation<digest_converter_internal::IsFixedWidthDigest<From>>,
        std::is_class<From>,
        std::disjunction<
            std::is_convertible<const From&, absl::string_view>,
            std::is_convertible<const From&, absl::Span<const char>>>>>> {
  static std::string Convert(const From& digest) {
    if constexpr (std::is_convertible_v<const From&, absl::string_view>) {
      return std::string(absl::string_view(digest));
    } else {
      const absl::Span<const char> span = digest;
      return std::string(span.data(), span.size());
    }
  }
};

// `DigestConverter<From, To>` extends `DigestConverterImpl<From, To>` with
// cv-qualification on `From` and `To` and with the case of `To` being a
// reference.

template <typename From, typename To, typename Enable = void>
struct DigestConverter;

template <typename From, typename To>
struct DigestConverter<From&, To&,
                       std::enable_if_t<std::is_convertible_v<From*, To*>>> {
  static To& Convert(From& digest) { return digest; }
};

template <typename From, typename To>
struct DigestConverter<
    From, To,
    std::enable_if_t<std::conjunction_v<
        std::negation<std::is_reference<To>>,
        digest_converter_internal::CanCallDigestConverterImpl<From, To>>>>
    : DigestConverterImpl<absl::remove_cvref_t<From>, std::remove_cv_t<To>> {
  static_assert(
      std::is_convertible_v<
          decltype(DigestConverterImpl<
                   absl::remove_cvref_t<From>,
                   std::remove_cv_t<To>>::Convert(std::declval<From>())),
          To>,
      "DigestConverterImpl<From, To>::Convert() must return To");
};

// `HasDigestConverter<From, To>::value` is `true` when
// `DigestConverter<From, To>` is defined or when `To` is `void`.
template <typename From, typename To>
struct HasDigestConverter
    : std::disjunction<
          std::is_void<To>,
          std::conjunction<std::is_lvalue_reference<To>,
                           std::is_lvalue_reference<From>,
                           std::is_convertible<std::remove_reference_t<From>*,
                                               std::remove_reference_t<To>*>>,
          std::conjunction<std::negation<std::is_reference<To>>,
                           digest_converter_internal::
                               CanCallDigestConverterImpl<From, To>>> {};

// Converts a digest returned by `digest_function` to another supported type.
//
// The digest is passed as `digest_function` to support `void`.

template <
    typename To, typename DigestFunction,
    std::enable_if_t<
        std::conjunction_v<
            std::negation<std::is_void<To>>,
            HasDigestConverter<decltype(std::declval<DigestFunction>()()), To>>,
        int> = 0>
inline To ConvertDigest(DigestFunction&& digest_function) {
  return DigestConverter<decltype(std::declval<DigestFunction>()()), To>::
      Convert(std::forward<DigestFunction>(digest_function)());
}

template <typename To, typename DigestFunction,
          std::enable_if_t<std::is_void_v<To>, int> = 0>
inline void ConvertDigest(DigestFunction&& digest_function) {
  std::forward<DigestFunction>(digest_function)();
}

namespace digest_converter_internal {

// A placeholder type to support an optional template parameter specifying the
// desired digest type, which precedes other template parameters to be deduced
// from function arguments.
//
// The optional template parameter should default to the digest type deduced
// from later template parameters, but this cannot be written directly because
// they are not in scope yet. Instead, the optional template parameter defaults
// to `NoConversion` and is resolved later.
class NoConversion;

template <typename From, typename To>
struct ResolveNoConversionImpl {
  using type = To;
};

template <typename From>
struct ResolveNoConversionImpl<From, NoConversion> {
  using type = From;
};

template <typename From, typename To>
using ResolveNoConversion = typename ResolveNoConversionImpl<From, To>::type;

template <typename From, typename To>
struct HasDigestConverterOrNoConversion : HasDigestConverter<From, To> {};

template <typename From>
struct HasDigestConverterOrNoConversion<From, NoConversion> : std::true_type {};

}  // namespace digest_converter_internal

}  // namespace riegeli

#endif  // RIEGELI_DIGESTS_DIGEST_CONVERTER_H_
