#pragma once

#include <async/core/policy/utils/selected.h>
#include <async/queue/utils/pop_one.h>

#include <algorithm>
#include <memory>
#include <span>
#include <type_traits>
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
    explicit WorkStealingStream(Queue & local_queue, QueueSpan steal_peers = {}, StealSelectionPolicy selection_policy = {}) noexcept(
        std::is_nothrow_move_constructible_v<StealSelectionPolicy>) :
        m_local_p(std::addressof(local_queue)), m_steal_peers(steal_peers), m_selection_policy(std::move(selection_policy)) {}
    WorkStealingStream(const WorkStealingStream &) = default;
    WorkStealingStream(WorkStealingStream &&) = default;
    WorkStealingStream & operator=(const WorkStealingStream &) = default;
    WorkStealingStream & operator=(WorkStealingStream &&) = default;
public:
    value_t * pullOne() noexcept
    {
        if (value_t * const value_p = queue::utils::pop_one<queue::utils::from_back>(m_local_p)) { return value_p; }
        if (m_steal_peers.empty()) { return nullptr; }
        for (Queue * queue_p : m_steal_peers | utils::selected(m_selection_policy)) {
            if (queue_p == m_local_p) { continue; }
            if (value_t * const value_p = queue::utils::pop_one(queue_p)) { return value_p; }
        }
        return nullptr;
    }
    bool isEmpty() const noexcept
    { return m_local_p->isEmpty() and std::ranges::all_of(m_steal_peers, &Queue::isEmpty); }
private:
    Queue * m_local_p;
    QueueSpan m_steal_peers;
    StealSelectionPolicy m_selection_policy;
};

} // namespace lcf::async::details
