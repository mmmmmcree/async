#pragma once

#include <async/core/policy/utils/selected.h>
#include <async/runtime/scheduling/declarations/enums.h>
#include <async/core/stream/declarations/concepts.h>
#include <async/core/stream/utils/pull_any.h>
#include <async/core/stream/utils/pull_one.h>

#include <algorithm>
#include <array>
#include <concepts>
#include <span>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <stream_c Stream, typename SelectionPolicy>
requires selection_policy_c<SelectionPolicy, std::span<Stream>>
class PriorityStream
{
    using Bands = std::array<Stream, k_priority_count>;

    template <typename MakeBand, std::size_t... Indices>
    static Bands make_bands(MakeBand & make_band, std::index_sequence<Indices...>)
    { return {make_band(k_priorities[Indices])...}; }
public:
    using value_t = stream_value_t<Stream>;
public:
    ~PriorityStream() noexcept = default;
    PriorityStream() = delete;
    template <typename MakeBand>
    requires std::same_as<std::invoke_result_t<MakeBand &, const Priority &>, Stream>
    explicit PriorityStream(MakeBand make_band, SelectionPolicy policy = {}) :
        m_bands(make_bands(make_band, std::make_index_sequence<k_priority_count> {})), m_policy(std::move(policy)) {}
    PriorityStream(const PriorityStream &) = default;
    PriorityStream(PriorityStream &&) = default;
    PriorityStream & operator=(const PriorityStream &) = default;
    PriorityStream & operator=(PriorityStream &&) = default;
public:
    value_t * pullOne() noexcept { return utils::pull_one(std::span<Stream> {m_bands} | utils::selected(m_policy)); }
    value_t * pullAny() noexcept requires drainable_stream_c<Stream> { return utils::pull_any(m_bands); }
    bool isEmpty() const noexcept
    {
        return std::ranges::all_of(m_bands, [](const Stream & stream) {
            if constexpr (std::is_pointer_v<Stream>) { return stream->isEmpty(); }
            else { return stream.isEmpty(); }
        });
    }
    void requeue(value_t & record) noexcept requires retry_stream_c<Stream>
    {
        auto & stream = m_bands[static_cast<std::size_t>(record.getPriority())];
        if constexpr (std::is_pointer_v<Stream>) { stream->requeue(record); }
        else { stream.requeue(record); }
    }
private:
    Bands m_bands;
    SelectionPolicy m_policy;
};

} // namespace lcf::async::details
