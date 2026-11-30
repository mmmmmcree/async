#pragma once

#include <async/config/macros.h>
#include <async/protocol.h>
#include <async/runtime/details/EventWaitOperation.h>

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <type_traits>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

class EventWaitSender;

class EventSignal
{
    template <typename, receiver_of_c<details::EventWaitCompletions>>
    friend class details::EventWaitOperation;

    static constexpr std::uintptr_t k_tag_mask = std::uintptr_t {3};
    static constexpr std::uintptr_t k_idle = 0;
    static constexpr std::uintptr_t k_pending_tag = 1;
    static constexpr std::uintptr_t k_closed = 2;
    static constexpr std::uintptr_t k_pending_step = std::uintptr_t {4};
    static constexpr std::uintptr_t k_pending_one = k_pending_step | k_pending_tag;
    static constexpr std::uintptr_t k_max_pending_state =
        (std::numeric_limits<std::uintptr_t>::max() & ~k_tag_mask) | k_pending_tag;

    static constexpr bool is_pending(std::uintptr_t state) noexcept
    { return (state & k_tag_mask) == k_pending_tag; }
    static constexpr bool is_waiter(std::uintptr_t state) noexcept
    { return (state & k_tag_mask) == 0 and state != k_idle; }
public:
    ~EventSignal() noexcept { this->close(); }
    EventSignal() noexcept = default;
    EventSignal(const EventSignal &) = delete;
    EventSignal(EventSignal &&) = delete;
    EventSignal & operator=(const EventSignal &) = delete;
    EventSignal & operator=(EventSignal &&) = delete;
public:
    EventWaitSender wait() noexcept;
    void notify() noexcept
    {
        std::uintptr_t state = m_state.load(std::memory_order_acquire);
        while (true) {
            if (state == k_closed) { return; }
            if (is_waiter(state)) {
                if (m_state.compare_exchange_weak(state, k_idle, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    reinterpret_cast<details::EventWaitNode *>(state)->m_executable.execute();
                    return;
                }
                continue;
            }
            std::uintptr_t next = state;
            if (state < k_max_pending_state) { next = (state | k_pending_tag) + k_pending_step; }
            if (m_state.compare_exchange_weak(state, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return;
            }
        }
    }
    void close() noexcept
    {
        const std::uintptr_t previous = m_state.exchange(k_closed, std::memory_order_acq_rel);
        if (is_waiter(previous)) {
            reinterpret_cast<details::EventWaitNode *>(previous)->m_executable.cancel();
        }
    }
    bool hasPending() const noexcept { return is_pending(m_state.load(std::memory_order_acquire)); }
    bool isClosed() const noexcept { return m_state.load(std::memory_order_acquire) == k_closed; }
private:
    details::EventEnqueueOutcome enqueueWaiter(details::EventWaitNode & node) noexcept
    {
        const auto node_addr = reinterpret_cast<std::uintptr_t>(std::addressof(node));
        std::uintptr_t state = m_state.load(std::memory_order_acquire);
        while (true) {
            if (state == k_closed) { return details::EventEnqueueOutcome::eClosed; }
            if (is_waiter(state)) { return details::EventEnqueueOutcome::eBusy; }
            if (is_pending(state)) {
                const std::uintptr_t next = state > k_pending_one ? state - k_pending_step : k_idle;
                if (m_state.compare_exchange_weak(state, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return details::EventEnqueueOutcome::eReady;
                }
                continue;
            }
            if (m_state.compare_exchange_weak(state, node_addr, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return details::EventEnqueueOutcome::eWaiting;
            }
        }
    }
    bool cancelWaiter(details::EventWaitNode & node) noexcept
    {
        std::uintptr_t expected = reinterpret_cast<std::uintptr_t>(std::addressof(node));
        return m_state.compare_exchange_strong(expected, k_idle, std::memory_order_acq_rel, std::memory_order_relaxed);
    }
private:
    std::atomic<std::uintptr_t> m_state {k_idle};
};

class EventWaitSender
{
public:
    using sender_concept = protocols::sender_t;
    using completion_signatures = details::EventWaitCompletions;
public:
    ~EventWaitSender() noexcept = default;
    EventWaitSender() = delete;
    explicit EventWaitSender(EventSignal & signal) noexcept : m_signal_p(std::addressof(signal)) {}
    EventWaitSender(const EventWaitSender &) noexcept = default;
    EventWaitSender(EventWaitSender &&) noexcept = default;
    EventWaitSender & operator=(const EventWaitSender &) noexcept = default;
    EventWaitSender & operator=(EventWaitSender &&) noexcept = default;
public:
    template <receiver_of_c<completion_signatures> Receiver>
    details::EventWaitOperation<EventSignal, Receiver> connect(Receiver receiver) const noexcept(
        std::is_nothrow_move_constructible_v<Receiver>)
    { return details::EventWaitOperation<EventSignal, Receiver> {*m_signal_p, std::move(receiver)}; }
private:
    EventSignal * m_signal_p;
};

inline EventWaitSender EventSignal::wait() noexcept { return EventWaitSender {*this}; }

} // namespace lcf::async
