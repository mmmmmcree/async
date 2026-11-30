#pragma once

#include <async/core/notify/declarations/concepts.h>
#include <async/queue/declarations/concepts.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <array>
#include <memory>
#include <system_error>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <producer_queue_c Queue, notify::notifier_c Notifier>
requires std::default_initializable<Queue>
    and requires(const typename Queue::value_t & record) { { record.getPriority() } noexcept -> std::same_as<Priority>; }
class PriorityQueueSink
{
    using QueueList = std::array<Queue, k_priority_count>;
public:
    using value_t = typename Queue::value_t;
public:
    ~PriorityQueueSink() noexcept = default;
    PriorityQueueSink() = delete;
    explicit PriorityQueueSink(Notifier notifier) noexcept(std::is_nothrow_default_constructible_v<Queue>
        and std::is_nothrow_move_constructible_v<Notifier>) : m_notifier(std::move(notifier)) {}
    PriorityQueueSink(const PriorityQueueSink &) = delete;
    PriorityQueueSink(PriorityQueueSink &&) = delete;
    PriorityQueueSink & operator=(const PriorityQueueSink &) = delete;
    PriorityQueueSink & operator=(PriorityQueueSink &&) = delete;
public:
    std::error_code receive(value_t & record) noexcept
    {
        const auto ec = this->getQueue(record.getPriority()).enqueue(record);
        if (not ec) { m_notifier.notifyAll(); }
        return ec;
    }
    Queue & getQueue(Priority priority) noexcept { return m_queues[priority_index(priority)]; }
private:
    QueueList m_queues;
    Notifier m_notifier;
};

template <producer_queue_c Queue, notify::notifier_c Notifier, typename Coordinator>
class SubmissionSink
{
    using Target = PriorityQueueSink<Queue, Notifier>;
public:
    using value_t = typename Target::value_t;
public:
    ~SubmissionSink() noexcept = default;
    SubmissionSink() = delete;
    SubmissionSink(Priority priority, Notifier notifier, Coordinator & coordinator) noexcept(
        std::is_nothrow_constructible_v<Target, Notifier &&>) :
        m_sink(std::move(notifier)), m_coordinator_p(std::addressof(coordinator)), m_priority(priority) {}
    SubmissionSink(const SubmissionSink &) = delete;
    SubmissionSink(SubmissionSink &&) = delete;
    SubmissionSink & operator=(const SubmissionSink &) = delete;
    SubmissionSink & operator=(SubmissionSink &&) = delete;
public:
    Priority getPriority() const noexcept { return m_priority; }
    Queue & getQueue(Priority priority) noexcept { return m_sink.getQueue(priority); }
    std::error_code receive(value_t & record) noexcept { return m_coordinator_p->trySubmit(m_sink, record); }
private:
    Target m_sink;
    Coordinator * m_coordinator_p;
    Priority m_priority;
};

} // namespace lcf::async::details
