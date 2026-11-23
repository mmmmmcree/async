#pragma once

#include <async/config/macros.h>
#include <async/core/notify/declarations/concepts.h>
#include <async/queue/declarations/concepts.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <array>
#include <type_traits>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <producer_queue_c Queue, notify::notifier_c Notifier>
class SubmissionSink
{
    using QueueList = std::array<Queue, k_priority_count>;
public:
    using value_t = typename Queue::value_t;
public:
    ~SubmissionSink() noexcept = default;
    SubmissionSink() = delete;
    explicit SubmissionSink(Notifier notifier) noexcept(std::is_nothrow_default_constructible_v<Queue>
        and std::is_nothrow_move_constructible_v<Notifier>) : m_notifier(std::move(notifier)) {}
    SubmissionSink(const SubmissionSink &) = delete;
    SubmissionSink(SubmissionSink &&) = delete;
    SubmissionSink & operator=(const SubmissionSink &) = delete;
    SubmissionSink & operator=(SubmissionSink &&) = delete;
public:
    std::error_code receive(value_t & record) noexcept
    {
        const auto ec = this->getQueue(record.getPriority()).enqueue(record);
        if (not ec) { m_notifier.notifyAll(); }
        return ec;
    }
    Queue & getQueue(Priority priority) noexcept { return m_queues[std::to_underlying(priority)]; }
private:
    QueueList m_queues;
    Notifier m_notifier;
};

} // namespace lcf::async
