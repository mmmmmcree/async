#pragma once

#include <atomic>
#include <cassert>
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
    bool tryEnter() noexcept
    {
        std::uint64_t state = m_state.load(std::memory_order_relaxed);
        while (not (state & k_closed_bit)) {
            if (m_state.compare_exchange_weak(state, state + 1, std::memory_order_acquire, std::memory_order_relaxed)) { return true; }
        }
        return false;
    }
    void leave() noexcept
    {
        const std::uint64_t previous = m_state.fetch_sub(1, std::memory_order_release);
        assert((previous & ~k_closed_bit) != 0);
        if (previous == k_closed_bit + 1) { m_state.notify_all(); }
    }
    bool close() noexcept { return (m_state.fetch_or(k_closed_bit, std::memory_order_acq_rel) & k_closed_bit) == 0; }
    bool isClosed() const noexcept { return (m_state.load(std::memory_order_acquire) & k_closed_bit) != 0; }
    bool isClosedAndQuiescent() const noexcept { return m_state.load(std::memory_order_acquire) == k_closed_bit; }
    void waitUntilQuiescent() const noexcept
    {
        assert(this->isClosed());
        for (auto state = m_state.load(std::memory_order_acquire); state != k_closed_bit; state = m_state.load(std::memory_order_acquire)) {
            m_state.wait(state, std::memory_order_acquire);
        }
    }
private:
    std::atomic<std::uint64_t> m_state {0};
};

} // namespace lcf::async::details
