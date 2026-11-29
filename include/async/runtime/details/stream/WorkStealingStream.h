#pragma once

#include <async/core/policy/utils/selected.h>
#include <async/queue/utils/pop_one.h>

#include <algorithm>
#include <cassert>
#include <span>
#include <utility>

namespace lcf::async::details {

template <consumer_queue_c Queue, typename StealSelectionPolicy>
requires Queue::k_supports_multiple_consumers and selection_policy_c<StealSelectionPolicy, std::span<Queue *>>
class WorkStealingStream
{
    using QueueSpan = std::span<Queue *>;
public:
    using value_t = typename Queue::value_t;
public:
    ~WorkStealingStream() noexcept = default;
    WorkStealingStream() = delete;
    WorkStealingStream(QueueSpan queues, std::size_t local_index, StealSelectionPolicy selection_policy = {}) noexcept(
        std::is_nothrow_move_constructible_v<StealSelectionPolicy>) :
        m_queues(queues), m_local_index(local_index), m_selection_policy(std::move(selection_policy))
    { assert(m_queues.empty() or m_local_index < m_queues.size()); }
    WorkStealingStream(const WorkStealingStream &) = default;
    WorkStealingStream(WorkStealingStream &&) = default;
    WorkStealingStream & operator=(const WorkStealingStream &) = default;
    WorkStealingStream & operator=(WorkStealingStream &&) = default;
public:
    value_t * pullOne() noexcept
    {
        if (m_queues.empty()) { return nullptr; }
        Queue * const local_p = m_queues[m_local_index];
        if (value_t * value_p = queue::utils::pop_one<queue::utils::from_back>(local_p)) { return value_p; }
        if (m_queues.size() == 1) { return nullptr; }
        for (Queue * queue_p : m_queues | utils::selected(m_selection_policy)) {
            if (queue_p == local_p) { continue; }
            if (value_t * value_p = queue::utils::pop_one(queue_p)) { return value_p; }
        }
        return nullptr;
    }
    bool isEmpty() const noexcept { return std::ranges::all_of(m_queues, [](Queue * queue_p) { return queue_p->isEmpty(); }); }
private:
    QueueSpan m_queues;
    std::size_t m_local_index;
    StealSelectionPolicy m_selection_policy;
};

} // namespace lcf::async::details
