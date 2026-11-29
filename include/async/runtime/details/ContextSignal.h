#pragma once

#include <async/core/notify/AnyWakeableRef.h>
#include <async/core/notify/AtomicSequenceSignal.h>

namespace lcf::async::details {

class ContextSignal
{
public:
    using observation_t = notify::AtomicSequenceSignal::observation_t;
public:
    ~ContextSignal() noexcept = default;
    ContextSignal() noexcept = default;
    ContextSignal(const ContextSignal &) = delete;
    ContextSignal(ContextSignal &&) = delete;
    ContextSignal & operator=(const ContextSignal &) = delete;
    ContextSignal & operator=(ContextSignal &&) = delete;
public:
    void setWakeTarget(notify::AnyWakeableRef wake_target) noexcept { m_wake_target = wake_target; }
    observation_t observe() const noexcept { return m_sequence.observe(); }
    void wait(observation_t observed) const noexcept { m_sequence.wait(observed); }
    void notifyOne() noexcept { m_sequence.notifyOne(); m_wake_target.wake(); }
    void notifyAll() noexcept { m_sequence.notifyAll(); m_wake_target.wake(); }
private:
    notify::AtomicSequenceSignal m_sequence;
    notify::AnyWakeableRef m_wake_target;
};

} // namespace lcf::async::details
