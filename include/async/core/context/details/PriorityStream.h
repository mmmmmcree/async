#pragma once

#include <async/core/policy/utils/selected.h>
#include <async/core/stream/declarations/concepts.h>
#include <async/core/stream/utils/pull_any.h>
#include <async/core/stream/utils/pull_one.h>

#include <algorithm>
#include <span>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <stream_c Stream, typename SelectionPolicy>
requires selection_policy_c<SelectionPolicy, std::span<Stream>>
class PriorityStream
{
public:
    using value_t = source_value_t<Stream>;
public:
    ~PriorityStream() noexcept = default;
    PriorityStream() = delete;
    explicit PriorityStream(std::span<Stream> priorities, SelectionPolicy policy = {}) :
        m_priorities(priorities), m_policy(std::move(policy)) {}
    PriorityStream(const PriorityStream &) = default;
    PriorityStream(PriorityStream &&) = default;
    PriorityStream & operator=(const PriorityStream &) = default;
    PriorityStream & operator=(PriorityStream &&) = default;
public:
    value_t * pullOne() noexcept { return utils::pull_one(m_priorities | utils::selected(m_policy)); }
    value_t * pullAny() noexcept requires drainable_stream_c<Stream> { return utils::pull_any(m_priorities); }
    bool isEmpty() const noexcept
    {
        return std::ranges::all_of(m_priorities, [](const Stream & stream) {
            if constexpr (std::is_pointer_v<Stream>) { return stream->isEmpty(); }
            else { return stream.isEmpty(); }
        });
    }
    void requeue(value_t & record) noexcept requires retry_stream_c<Stream>
    {
        auto & stream = m_priorities[static_cast<std::size_t>(record.getPriority())];
        if constexpr (std::is_pointer_v<Stream>) { stream->requeue(record); }
        else { stream.requeue(record); }
    }
private:
    std::span<Stream> m_priorities;
    SelectionPolicy m_policy;
};

} // namespace lcf::async::details
