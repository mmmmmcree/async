#pragma once

#include <async/core/driver/declarations/structs.h>
#include <async/core/executable/AnyExecutableRef.h>
#include <async/core/notify/declarations/concepts.h>
#include <async/runtime/declarations/concepts.h>
#include <async/runtime/scheduling/SchedulingRecord.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <system_error>

namespace lcf::async::details {

template <template <typename, typename> typename TimedQueue, notify::signal_c Signal>
requires runtime_timed_queue_c<TimedQueue>
class TimedEngine
{
public:
    using record_t = TimedSchedulingRecord<AnyExecutableRef, TimedQueue>;
    using clock_t = typename record_t::clock_t;
private:
    using rep_t = typename clock_t::rep;
    using duration_t = typename clock_t::duration;
    using time_point_t = typename clock_t::time_point;
    using Queue = TimedQueue<record_t, EarlierDeadline>;
    static constexpr rep_t k_max_rep = time_point_t::max().time_since_epoch().count();
public:
    ~TimedEngine() noexcept = default;
    TimedEngine() = delete;
    explicit TimedEngine(Signal & signal) noexcept : m_signal_p(std::addressof(signal)) {}
    TimedEngine(const TimedEngine &) = delete;
    TimedEngine(TimedEngine &&) = delete;
    TimedEngine & operator=(const TimedEngine &) = delete;
    TimedEngine & operator=(TimedEngine &&) = delete;
public:
    template <typename StopToken>
    std::error_code schedule(record_t & record, const StopToken & stop_token) noexcept
    {
        bool moved_earlier = false;
        {
            const std::lock_guard lock {m_mutex};
            if (m_closed or stop_token.stop_requested()) {
                return std::make_error_code(std::errc::operation_canceled);
            }
            const record_t * const earliest_p = m_timed_queue.top();
            moved_earlier = not earliest_p or record.getDeadline() < earliest_p->getDeadline();
            m_timed_queue.push(record);
            if (moved_earlier) { this->syncEarliestDeadlineLocked(); }
            m_active_count.fetch_add(1, std::memory_order_release);
        }
        if (moved_earlier) { m_signal_p->notifyAll(); }
        return {};
    }
    bool cancel(record_t & record) noexcept
    {
        {
            const std::lock_guard lock {m_mutex};
            if (not m_timed_queue.isLinked(record)) { return false; }
            const bool was_earliest = m_timed_queue.top() == std::addressof(record);
            m_timed_queue.erase(record);
            if (was_earliest) { this->syncEarliestDeadlineLocked(); }
        }
        this->releaseActive();
        return true;
    }
    StepReport driveOne() noexcept
    {
        if (this->canWait()) { return {}; }
        record_t * due_p = nullptr;
        {
            const std::lock_guard lock {m_mutex};
            if (const record_t * const top_p = m_timed_queue.top();
                top_p and top_p->getDeadline() <= clock_t::now()) {
                due_p = m_timed_queue.pop();
                this->syncEarliestDeadlineLocked();
            }
        }
        if (not due_p) { return {}; }
        due_p->getExecutable().execute();
        this->releaseActive();
        return StepReport::make_from_succeeded();
    }
    void close() noexcept
    {
        {
            const std::lock_guard lock {m_mutex};
            if (m_closed) { return; }
            m_closed = true;
        }
        m_signal_p->notifyAll();
    }
    void cancelRemaining() noexcept
    {
        this->close();
        while (true) {
            record_t * record_p = nullptr;
            {
                const std::lock_guard lock {m_mutex};
                record_p = m_timed_queue.pop();
                this->syncEarliestDeadlineLocked();
            }
            if (not record_p) { return; }
            record_p->getExecutable().cancel();
            this->releaseActive();
        }
    }
    bool isEmpty() const noexcept { return m_active_count.load(std::memory_order_acquire) == 0; }
    time_point_t getWakeTime() const noexcept
    { return time_point_t {duration_t {m_earliest_deadline.load(std::memory_order_acquire)}}; }
    bool canWait() const noexcept
    {
        const auto wake_time = this->getWakeTime();
        return wake_time == time_point_t::max() or wake_time > clock_t::now();
    }
    void wake() noexcept
    {
        m_wake_pending.store(true, std::memory_order_release);
        m_signal_p->notifyAll();
    }
    void wakeWaiters() noexcept
    {
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (m_waiter_count.load(std::memory_order_acquire) == 0) { return; }
        const std::lock_guard lock {m_mutex};
        m_wake_condition.notify_all();
    }
    std::error_code waitUntil(time_point_t deadline, typename Signal::observation_t observed) noexcept
    {
        std::unique_lock lock {m_mutex};
        const auto wake_time = std::min(deadline, this->getWakeTime());
        if (wake_time == time_point_t::min()) { return {}; }
        const auto wakeup_ready = [this, observed] noexcept {
            return m_wake_pending.exchange(false, std::memory_order_acq_rel)
                or m_signal_p->observe() != observed;
        };
        if (wakeup_ready() or (wake_time != time_point_t::max() and wake_time <= clock_t::now())) { return {}; }
        m_waiter_count.fetch_add(1, std::memory_order_seq_cst);
        if (wake_time == time_point_t::max()) { m_wake_condition.wait(lock, wakeup_ready); }
        else { m_wake_condition.wait_until(lock, wake_time, wakeup_ready); }
        m_waiter_count.fetch_sub(1, std::memory_order_release);
        return {};
    }
private:
    void releaseActive() noexcept
    {
        if (m_active_count.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            m_signal_p->notifyAll();
        }
    }
    void syncEarliestDeadlineLocked() noexcept
    {
        const record_t * const top_p = m_timed_queue.top();
        const rep_t next_rep = top_p ? top_p->getDeadline().time_since_epoch().count() : k_max_rep;
        m_earliest_deadline.store(next_rep, std::memory_order_release);
    }
private:
    Signal * m_signal_p;
    Queue m_timed_queue {};
    mutable std::mutex m_mutex;
    std::condition_variable m_wake_condition;
    std::atomic<rep_t> m_earliest_deadline {k_max_rep};
    std::atomic<std::size_t> m_active_count {0};
    std::atomic<std::uint32_t> m_waiter_count {0};
    std::atomic<bool> m_wake_pending {false};
    bool m_closed = false;
};

} // namespace lcf::async::details
