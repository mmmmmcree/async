#pragma once

#include <async/core/notify/AtomicSequenceSignal.h>
#include <async/core/notify/SemaphoreEvent.h>

namespace lcf::async::details {

class ContextSignal
{
public:
    using observation_t = notify::AtomicSequenceSignal::observation_t;

    observation_t observe() const noexcept { return m_sequence.observe(); }
    void wait(observation_t observed) const noexcept { m_sequence.wait(observed); }
    void waitUntil(std::chrono::steady_clock::time_point deadline) noexcept { (void)m_owner_event.waitUntil(deadline); }

    void wakeOwner() noexcept { m_owner_event.wake(); }
    void notifyOne() noexcept { m_sequence.notifyOne(); this->wakeOwner(); }
    void notifyAll() noexcept { m_sequence.notifyAll(); this->wakeOwner(); }

private:
    notify::AtomicSequenceSignal m_sequence;
    notify::SemaphoreEvent m_owner_event;
};

} // namespace lcf::async::details
