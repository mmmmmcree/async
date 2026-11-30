#pragma once

#include <async/core/policy/utils/selected.h>
#include <async/queue/intrusive/Queue.h>
#include <async/queue/utils/pop_one.h>

#include <algorithm>
#include <span>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <consumer_queue_c Queue, typename InputSelectionPolicy>
requires linked_node_c<typename Queue::value_t> and selection_policy_c<InputSelectionPolicy, std::span<Queue *>>
class DispatchRequestStream
{
public:
    using value_t = typename Queue::value_t;
public:
    ~DispatchRequestStream() noexcept = default;
    DispatchRequestStream() = delete;
    explicit DispatchRequestStream(std::span<Queue *> queues, InputSelectionPolicy input_policy = {}) noexcept(
        std::is_nothrow_move_constructible_v<InputSelectionPolicy>) :
        m_queues(queues), m_input_policy(std::move(input_policy)) {}
    DispatchRequestStream(const DispatchRequestStream &) = delete;
    DispatchRequestStream(DispatchRequestStream &&) = delete;
    DispatchRequestStream & operator=(const DispatchRequestStream &) = delete;
    DispatchRequestStream & operator=(DispatchRequestStream &&) = delete;
public:
    value_t * pullOne() noexcept
    {
        if (not m_pending_requests.isEmpty() and std::exchange(m_prefer_pending, not m_prefer_pending)) {
            return m_pending_requests.pop();
        }
        if (value_t * const record_p = queue::utils::pop_one(m_queues | utils::selected(m_input_policy))) {
            return record_p;
        }
        return m_pending_requests.pop();
    }
    value_t * pullAny() noexcept
    {
        if (value_t * const record_p = m_pending_requests.pop()) { return record_p; }
        return queue::utils::pop_one(m_queues);
    }
    void requeue(value_t & record) noexcept { m_pending_requests.pushBack(record); }
    bool isEmpty() const noexcept
    { return m_pending_requests.isEmpty() and std::ranges::all_of(m_queues, &Queue::isEmpty); }
private:
    std::span<Queue *> m_queues;
    queue::intrusive::Queue<value_t> m_pending_requests;
    InputSelectionPolicy m_input_policy;
    bool m_prefer_pending = false;
};

} // namespace lcf::async::details
