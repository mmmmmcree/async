#pragma once

#include <async/core/sink/declarations/concepts.h>

#include <memory>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <sink_c Sink, typename Coordinator>
requires (not rejecting_sink_c<Sink>)
class TrackedCompletionSink
{
public:
    using value_t = typename Sink::value_t;
public:
    ~TrackedCompletionSink() noexcept = default;
    TrackedCompletionSink() = delete;
    TrackedCompletionSink(Sink sink, Coordinator & coordinator) noexcept(std::is_nothrow_move_constructible_v<Sink>) :
        m_sink(std::move(sink)), m_coordinator_p(std::addressof(coordinator)) {}
    TrackedCompletionSink(const TrackedCompletionSink &) = default;
    TrackedCompletionSink(TrackedCompletionSink &&) = default;
    TrackedCompletionSink & operator=(const TrackedCompletionSink &) = default;
    TrackedCompletionSink & operator=(TrackedCompletionSink &&) = default;
public:
    void receive(value_t & record) noexcept
    {
        m_sink.receive(record);
        m_coordinator_p->complete();
    }
private:
    Sink m_sink;
    Coordinator * m_coordinator_p;
};

} // namespace lcf::async::details
