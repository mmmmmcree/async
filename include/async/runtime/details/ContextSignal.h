#pragma once

#include <async/core/notify/AtomicSequenceSignal.h>
#include <async/runtime/WakeHandle.h>

namespace lcf::async::details {

class ContextSignal
{
public:
    using observation_t = notify::AtomicSequenceSignal::observation_t;
public:
    ~ContextSignal() noexcept = default;
    explicit ContextSignal(WakeHandle wake_handle = {}) noexcept : m_wake_handle(wake_handle) {}
    ContextSignal(const ContextSignal &) = delete;
    ContextSignal(ContextSignal &&) = delete;
    ContextSignal & operator=(const ContextSignal &) = delete;
    ContextSignal & operator=(ContextSignal &&) = delete;
public:
    observation_t observe() const noexcept { return m_sequence.observe(); }
    void wait(observation_t observed) const noexcept { m_sequence.wait(observed); }
    void notifyOne() noexcept { m_sequence.notifyOne(); m_wake_handle.wake(); }
    void notifyAll() noexcept { m_sequence.notifyAll(); m_wake_handle.wake(); }
private:
    notify::AtomicSequenceSignal m_sequence;
    WakeHandle m_wake_handle;
};

} // namespace lcf::async::details
