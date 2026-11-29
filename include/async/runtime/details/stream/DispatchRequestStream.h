#pragma once

#include <async/core/declarations/constructible.h>
#include <async/core/policy/utils/selected.h>
#include <async/queue/intrusive/Queue.h>
#include <async/queue/utils/pop_one.h>

#include <algorithm>
#include <array>
#include <span>
#include <utility>

namespace lcf::async::details {

template <consumer_queue_c Queue, typename InputSelectionPolicy, typename RequestSelectionPolicy>
requires linked_node_c<typename Queue::value_t> and selection_policy_c<InputSelectionPolicy, std::span<Queue *>>
class DispatchRequestStream
{
    enum class Source { eIncoming, ePending };
    inline static constexpr std::array k_sources {Source::eIncoming, Source::ePending};
    static_assert(selection_policy_c<RequestSelectionPolicy, std::span<const Source>>);
public:
    using value_t = typename Queue::value_t;
public:
    ~DispatchRequestStream() noexcept = default;
    DispatchRequestStream() = delete;
    explicit DispatchRequestStream(std::span<Queue *> queues, InputSelectionPolicy input_policy = {},
        RequestSelectionPolicy request_policy = {}) noexcept(all_nothrow_move_constructible_c<InputSelectionPolicy, RequestSelectionPolicy>) :
        m_queues(queues), m_input_policy(std::move(input_policy)), m_request_policy(std::move(request_policy)) {}
    DispatchRequestStream(const DispatchRequestStream &) = delete;
    DispatchRequestStream(DispatchRequestStream &&) = delete;
    DispatchRequestStream & operator=(const DispatchRequestStream &) = delete;
    DispatchRequestStream & operator=(DispatchRequestStream &&) = delete;
public:
    value_t * pullOne() noexcept
    {
        for (const Source source : k_sources | utils::selected(m_request_policy)) {
            value_t * record_p = source == Source::ePending
                ? queue::utils::pop_one(m_pending_requests)
                : queue::utils::pop_one(m_queues | utils::selected(m_input_policy));
            if (record_p) { return record_p; }
        }
        return nullptr;
    }
    value_t * pullAny() noexcept
    {
        if (value_t * record_p = queue::utils::pop_one(m_pending_requests)) { return record_p; }
        return queue::utils::pop_one(m_queues);
    }
    void requeue(value_t & record) noexcept { m_pending_requests.pushBack(record); }
    bool isEmpty() const noexcept
    { return m_pending_requests.isEmpty() and std::ranges::all_of(m_queues, [](Queue * queue_p) { return queue_p->isEmpty(); }); }
private:
    std::span<Queue *> m_queues;
    queue::intrusive::Queue<value_t> m_pending_requests;
    InputSelectionPolicy m_input_policy;
    RequestSelectionPolicy m_request_policy;
};

} // namespace lcf::async::details
