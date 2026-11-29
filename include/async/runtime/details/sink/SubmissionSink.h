#pragma once

#include <async/core/sink/declarations/concepts.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <memory>
#include <utility>

namespace lcf::async::details {

template <rejecting_sink_c Sink, typename Coordinator>
class SubmissionSink
{
public:
    using value_t = typename Sink::value_t;
public:
    ~SubmissionSink() noexcept = default;
    SubmissionSink() = delete;
    template <typename Notifier>
    requires std::constructible_from<Sink, Notifier &&>
    SubmissionSink(Priority priority, Notifier notifier, Coordinator & coordinator) noexcept(
        std::is_nothrow_constructible_v<Sink, Notifier &&>) :
        m_sink(std::move(notifier)), m_coordinator_p(std::addressof(coordinator)), m_priority(priority) {}
    SubmissionSink(const SubmissionSink &) = delete;
    SubmissionSink(SubmissionSink &&) = delete;
    SubmissionSink & operator=(const SubmissionSink &) = delete;
    SubmissionSink & operator=(SubmissionSink &&) = delete;
public:
    Priority getPriority() const noexcept { return m_priority; }
    auto & getQueue(Priority priority) noexcept { return m_sink.getQueue(priority); }
    std::error_code receive(value_t & record) noexcept { return m_coordinator_p->trySubmit(m_sink, record); }
private:
    Sink m_sink;
    Coordinator * m_coordinator_p;
    Priority m_priority;
};

} // namespace lcf::async::details
