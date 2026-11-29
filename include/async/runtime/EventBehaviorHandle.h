#pragma once

#include <async/config/macros.h>

#include <chrono>
#include <cstdint>
#include <variant>

LCF_ASYNC_EXPORT
namespace lcf::async {

enum class EventBehaviorSignal : std::uint8_t { eReady, eStopped };

class EventBehaviorHandle
{
public:
    using clock_t = std::chrono::steady_clock;
    using notification_t = std::variant<EventBehaviorSignal, clock_t::time_point>;
    using notification_function_t = void (*)(void *, notification_t) noexcept;
public:
    ~EventBehaviorHandle() noexcept = default;
    EventBehaviorHandle() = delete;
    EventBehaviorHandle(void * state_p, notification_function_t notify_f) noexcept : m_state_p(state_p), m_notify_f(notify_f) {}
    EventBehaviorHandle(const EventBehaviorHandle &) noexcept = default;
    EventBehaviorHandle(EventBehaviorHandle &&) noexcept = default;
    EventBehaviorHandle & operator=(const EventBehaviorHandle &) noexcept = default;
    EventBehaviorHandle & operator=(EventBehaviorHandle &&) noexcept = default;
public:
    void notifyReady() const noexcept { m_notify_f(m_state_p, EventBehaviorSignal::eReady); }
    void wakeAt(clock_t::time_point deadline) const noexcept { m_notify_f(m_state_p, deadline); }
    void wakeAfter(clock_t::duration delay) const noexcept { this->wakeAt(deadline_after(delay)); }
    void cancelWake() const noexcept { this->wakeAt(clock_t::time_point::max()); }
    void notifyStopped() const noexcept { m_notify_f(m_state_p, EventBehaviorSignal::eStopped); }
private:
    static clock_t::time_point deadline_after(clock_t::duration delay) noexcept
    {
        if (delay <= clock_t::duration::zero()) { return clock_t::time_point::min(); }
        // time_point::max() cancels the timer, so clamp overflow one tick earlier.
        constexpr auto latest = clock_t::time_point::max() - clock_t::duration {1};
        const auto now = clock_t::now();
        return now > latest - delay ? latest : now + delay;
    }
private:
    void * m_state_p;
    notification_function_t m_notify_f;
};

} // namespace lcf::async
