#pragma once

#include <async/config/macros.h>

#include <concepts>
#include <ranges>
#include <type_traits>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Stream>
using stream_object_t = std::remove_pointer_t<std::remove_reference_t<Stream>>;

template <typename Stream>
using stream_value_t = typename stream_object_t<Stream>::value_t;

template <typename Stream>
concept stream_c = requires(stream_object_t<Stream> & stream, const stream_object_t<Stream> & const_stream) {
    typename stream_value_t<Stream>;
    { stream.pullOne() } noexcept -> std::same_as<stream_value_t<Stream> *>;
    { const_stream.isEmpty() } noexcept -> std::same_as<bool>;
};

template <typename Stream>
concept retry_stream_c = stream_c<Stream> and requires(stream_object_t<Stream> & stream, stream_value_t<Stream> & value) {
    { stream.requeue(value) } noexcept -> std::same_as<void>;
};

// Cleanup bypasses selection policies so every remaining source can be visited.
template <typename Stream>
concept drainable_stream_c = stream_c<Stream> and requires(stream_object_t<Stream> & stream) {
    { stream.pullAny() } noexcept -> std::same_as<stream_value_t<Stream> *>;
};

template <typename Streams>
concept stream_range_c = std::ranges::input_range<Streams>
    and (std::is_lvalue_reference_v<std::ranges::range_reference_t<Streams>>
        or std::is_pointer_v<std::remove_reference_t<std::ranges::range_reference_t<Streams>>>)
    and stream_c<std::ranges::range_reference_t<Streams>>;

template <typename Streams>
concept drainable_stream_range_c = std::ranges::input_range<Streams>
    and (std::is_lvalue_reference_v<std::ranges::range_reference_t<Streams>>
        or std::is_pointer_v<std::remove_reference_t<std::ranges::range_reference_t<Streams>>>)
    and drainable_stream_c<std::ranges::range_reference_t<Streams>>;

} // namespace lcf::async
