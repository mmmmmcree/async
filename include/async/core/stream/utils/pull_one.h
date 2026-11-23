#pragma once

#include <async/core/stream/declarations/concepts.h>

#include <ranges>
#include <type_traits>

LCF_ASYNC_EXPORT
namespace lcf::async::utils {

template <stream_c Stream>
requires (not std::is_pointer_v<std::remove_reference_t<Stream>>)
stream_value_t<Stream> * pull_one(Stream & stream) noexcept
{ return stream.pullOne(); }

template <stream_c Stream>
requires (not std::is_pointer_v<Stream>)
stream_value_t<Stream> * pull_one(Stream * stream_p) noexcept { return pull_one(*stream_p); }

template <stream_range_c Streams>
stream_value_t<std::ranges::range_reference_t<Streams>> * pull_one(Streams && streams) noexcept
{
    for (auto && stream : streams) {
        if (auto * value_p = pull_one(stream)) { return value_p; }
    }
    return nullptr;
}

} // namespace lcf::async::utils
