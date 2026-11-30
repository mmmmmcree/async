#pragma once

#include <atomic>
#include <cstdint>

namespace lcf::async::details {

class ActivityGate
{
    static constexpr std::uint64_t k_closed_bit = std::uint64_t {1} << 63;
public:
    ~ActivityGate() noexcept = default;
    ActivityGate() noexcept = default;
    ActivityGate(const ActivityGate &) = delete;
    ActivityGate(ActivityGate &&) = delete;
    ActivityGate & operator=(const ActivityGate &) = delete;
    ActivityGate & operator=(ActivityGate &&) = delete;
public:
    template <typename Action>
    bool tryRun(Action && action) noexcept
    {
        if (not this->tryEnter()) { return false; }
        action();
        this->leave();
        return true;
    }
    bool close() noexcept { return (m_state.fetch_or(k_closed_bit, std::memory_order_acq_rel) & k_closed_bit) == 0; }
    bool isClosed() const noexcept { return (m_state.load(std::memory_order_acquire) & k_closed_bit) != 0; }
    bool isClosedAndQuiescent() const noexcept { return m_state.load(std::memory_order_acquire) == k_closed_bit; }
    void closeAndWait() noexcept
    {
        (void)this->close();
        for (auto state = m_state.load(std::memory_order_acquire); state != k_closed_bit; state = m_state.load(std::memory_order_acquire)) {
            m_state.wait(state, std::memory_order_acquire);
        }
    }
private:
    bool tryEnter() noexcept
    {
        std::uint64_t state = m_state.load(std::memory_order_relaxed);
        while (not (state & k_closed_bit)) {
            if (m_state.compare_exchange_weak(state, state + 1, std::memory_order_acq_rel, std::memory_order_relaxed)) { return true; }
        }
        return false;
    }
    void leave() noexcept
    {
        if (m_state.fetch_sub(1, std::memory_order_acq_rel) == k_closed_bit + 1) { m_state.notify_all(); }
    }
private:
    std::atomic<std::uint64_t> m_state {0};
};

} // namespace lcf::async::details
