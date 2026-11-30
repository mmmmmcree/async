#pragma once

#include <async/core/notify/AtomicSequenceSignal.h>
#include <async/core/wake/AnyWakeableRef.h>

namespace lcf::async::details {

class ContextSignal
{
public:
    using observation_t = notify::AtomicSequenceSignal::observation_t;
    using wake_function_t = void (*)(void *) noexcept;
public:
    ~ContextSignal() noexcept = default;
    ContextSignal() = delete;
    ContextSignal(void * waiter_state_p, wake_function_t waiter_wake_f, AnyWakeableRef wake_target = {}) noexcept :
        m_waiter_state_p(waiter_state_p), m_waiter_wake_f(waiter_wake_f), m_wake_target(wake_target) {}
    ContextSignal(const ContextSignal &) = delete;
    ContextSignal(ContextSignal &&) = delete;
    ContextSignal & operator=(const ContextSignal &) = delete;
    ContextSignal & operator=(ContextSignal &&) = delete;
public:
    observation_t observe() const noexcept { return m_sequence.observe(); }
    void wait(observation_t observed) const noexcept { m_sequence.wait(observed); }
    void notifyOne() noexcept
    {
        m_sequence.notifyOne();
        this->wakeTargets();
    }
    void notifyAll() noexcept
    {
        m_sequence.notifyAll();
        this->wakeTargets();
    }
private:
    void wakeTargets() const noexcept
    {
        m_waiter_wake_f(m_waiter_state_p);
        m_wake_target.wake();
    }
private:
    notify::AtomicSequenceSignal m_sequence;
    void * m_waiter_state_p;
    wake_function_t m_waiter_wake_f;
    AnyWakeableRef m_wake_target;
};

} // namespace lcf::async::details
