#pragma once

#include <async/core/notify/AtomicSequenceSignal.h>
#include <async/core/notify/SemaphoreEvent.h>
#include <async/runtime/WakeHandle.h>

namespace lcf::async::details {

class ContextSignal
{
public:
    using observation_t = notify::AtomicSequenceSignal::observation_t;
public:
    explicit ContextSignal(WakeHandle wake_handle = {}) noexcept : m_wake_handle(wake_handle) {}
public:
    observation_t observe() const noexcept { return m_sequence.observe(); }
    void wait(observation_t observed) const noexcept { m_sequence.wait(observed); }
    void waitUntil(std::chrono::steady_clock::time_point deadline) noexcept { (void)m_owner_event.waitUntil(deadline); }
    void wake() noexcept { m_owner_event.wake(); m_wake_handle.wake(); }
    void notifyOne() noexcept { m_sequence.notifyOne(); this->wake(); }
    void notifyAll() noexcept { m_sequence.notifyAll(); this->wake(); }
private:
    notify::AtomicSequenceSignal m_sequence;
    notify::SemaphoreEvent m_owner_event;
    WakeHandle m_wake_handle;
};

} // namespace lcf::async::details
