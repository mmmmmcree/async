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
    using notification_t = std::variant<EventBehaviorSignal, clock_t::time_point, clock_t::duration>;
    using notification_function_t = void (*)(void *, notification_t) noexcept;
public:
    ~EventBehaviorHandle() noexcept = default;
    EventBehaviorHandle() noexcept = default;
    EventBehaviorHandle(void * state_p, notification_function_t notify_f) noexcept :
        m_state_p(state_p), m_notify_f(notify_f) {}
    EventBehaviorHandle(const EventBehaviorHandle &) noexcept = default;
    EventBehaviorHandle(EventBehaviorHandle &&) noexcept = default;
    EventBehaviorHandle & operator=(const EventBehaviorHandle &) noexcept = default;
    EventBehaviorHandle & operator=(EventBehaviorHandle &&) noexcept = default;
    explicit operator bool() const noexcept { return m_state_p != nullptr and m_notify_f != nullptr; }
public:
    void notifyReady() const noexcept { if (m_notify_f) { m_notify_f(m_state_p, EventBehaviorSignal::eReady); } }
    void wakeAt(clock_t::time_point deadline) const noexcept { if (m_notify_f) { m_notify_f(m_state_p, deadline); } }
    void wakeAfter(clock_t::duration delay) const noexcept { if (m_notify_f) { m_notify_f(m_state_p, delay); } }
    void cancelWake() const noexcept { this->wakeAt(clock_t::time_point::max()); }
    void notifyStopped() const noexcept { if (m_notify_f) { m_notify_f(m_state_p, EventBehaviorSignal::eStopped); } }
private:
    void * m_state_p = nullptr;
    notification_function_t m_notify_f = nullptr;
};

} // namespace lcf::async
