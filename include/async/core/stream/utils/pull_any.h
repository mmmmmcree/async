#pragma once

#include <async/core/stream/declarations/concepts.h>

#include <ranges>
#include <type_traits>

LCF_ASYNC_EXPORT
namespace lcf::async::utils {

template <drainable_stream_c Stream>
requires (not std::is_pointer_v<std::remove_reference_t<Stream>>)
stream_value_t<Stream> * pull_any(Stream & stream) noexcept
{ return stream.pullAny(); }

template <drainable_stream_c Stream>
requires (not std::is_pointer_v<Stream>)
stream_value_t<Stream> * pull_any(Stream * stream_p) noexcept { return pull_any(*stream_p); }

template <drainable_stream_range_c Streams>
stream_value_t<std::ranges::range_reference_t<Streams>> * pull_any(Streams && streams) noexcept
{
    for (auto && stream : streams) {
        if (auto * value_p = pull_any(stream)) { return value_p; }
    }
    return nullptr;
}

} // namespace lcf::async::utils
