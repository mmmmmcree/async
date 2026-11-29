#pragma once

#include <async/core/notify/declarations/concepts.h>
#include <async/queue/declarations/concepts.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <array>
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
    const Queue & getQueue(Priority priority) const noexcept { return m_queues[priority_index(priority)]; }
private:
    QueueList m_queues;
    Notifier m_notifier;
};

} // namespace lcf::async::details
