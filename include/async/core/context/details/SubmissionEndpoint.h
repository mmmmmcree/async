#pragma once

#include <async/core/scheduling/declarations/enums.h>
#include <async/core/sink/declarations/concepts.h>

#include <utility>

namespace lcf::async::details {

template <typename Queue, rejecting_sink_c Sink, typename Coordinator>
class SubmissionEndpoint
{
public:
    using value_t = typename Sink::value_t;
public:
    ~SubmissionEndpoint() noexcept = default;
    SubmissionEndpoint() = delete;
    template <typename Notifier>
    SubmissionEndpoint(Priority priority, Notifier notifier, Coordinator & coordinator) :
        m_sink(std::move(notifier)), m_coordinator_p(&coordinator), m_priority(priority) {}
    SubmissionEndpoint(const SubmissionEndpoint &) = delete;
    SubmissionEndpoint(SubmissionEndpoint &&) = delete;
    SubmissionEndpoint & operator=(const SubmissionEndpoint &) = delete;
    SubmissionEndpoint & operator=(SubmissionEndpoint &&) = delete;
public:
    Priority getPriority() const noexcept { return m_priority; }
    Queue & getQueue(Priority priority) noexcept { return m_sink.getQueue(priority); }
    std::error_code receive(value_t & record) noexcept
    {
        if (not m_coordinator_p->beginSubmission()) { return std::make_error_code(std::errc::operation_canceled); }
        const auto ec = m_sink.receive(record);
        if (ec) { m_coordinator_p->complete(); }
        m_coordinator_p->endSubmission();
        return ec;
    }
private:
    Sink m_sink;
    Coordinator * m_coordinator_p;
    Priority m_priority;
};

} // namespace lcf::async::details
