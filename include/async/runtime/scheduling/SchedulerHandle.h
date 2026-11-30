#pragma once

#include <async/config/macros.h>
#include <async/core/sink/declarations/concepts.h>
#include <async/execution/queries.h>
#include <async/protocol.h>
#include <async/runtime/scheduling/declarations/concepts.h>
#include <async/runtime/scheduling/details/ScheduleAtSender.h>
#include <async/runtime/scheduling/details/ScheduleSender.h>

#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <scheduling_sink_c Sink>
class SchedulerHandle
{
    using Sender = details::ScheduleSender<SchedulerHandle>;
public:
    using scheduler_concept = protocols::scheduler_t;
    using record_t = typename Sink::value_t;
    using executable_t = typename record_t::executable_t;
public:
    ~SchedulerHandle() noexcept = default;
    SchedulerHandle() = delete;
    SchedulerHandle(Sink & sink, std::uint32_t scheduler_index, Priority priority) noexcept :
        m_sink_p(std::addressof(sink)), m_scheduler_index(scheduler_index), m_priority(priority) {}
    SchedulerHandle(const SchedulerHandle &) noexcept = default;
    SchedulerHandle(SchedulerHandle &&) noexcept = default;
    SchedulerHandle & operator=(const SchedulerHandle &) noexcept = default;
    SchedulerHandle & operator=(SchedulerHandle &&) noexcept = default;
    bool operator==(const SchedulerHandle &) const noexcept = default;
public:
    constexpr exec::forward_progress_guarantee query(exec::get_forward_progress_guarantee_t) const noexcept
    { return exec::forward_progress_guarantee::weakly_parallel; }
    Sender schedule() const noexcept { return Sender {*this}; }
    std::error_code submit(record_t & record) const noexcept
    {
        record.setSchedulerIndex(m_scheduler_index);
        record.setPriority(m_priority);
        return m_sink_p->receive(record);
    }
    SchedulerHandle & setPriority(Priority priority) noexcept { m_priority = priority; return *this; }
    Priority getPriority() const noexcept { return m_priority; }
private:
    Sink * m_sink_p;
    std::uint32_t m_scheduler_index;
    Priority m_priority;
};

template <timed_backend_c Backend, optional_record_scheduler_c TargetScheduler = void>
class TimedSchedulerHandle
{
    static constexpr bool k_has_target = not std::is_void_v<TargetScheduler>;
    using CompletionScheduler = std::conditional_t<k_has_target, TargetScheduler, TimedSchedulerHandle>;
    struct EmptyTarget { bool operator==(const EmptyTarget &) const noexcept = default; };
    using TargetStorage = std::conditional_t<k_has_target, TargetScheduler, EmptyTarget>;
public:
    using scheduler_concept = protocols::scheduler_t;
    using clock_t = typename Backend::clock_t;
    using timed_sender_t = details::ScheduleAtSender<Backend, TargetScheduler, CompletionScheduler>;
public:
    ~TimedSchedulerHandle() noexcept = default;
    TimedSchedulerHandle() = delete;
    explicit TimedSchedulerHandle(Backend & timed) noexcept requires (not k_has_target) :
        m_timed_p(std::addressof(timed)) {}
    TimedSchedulerHandle(Backend & timed, TargetStorage target_scheduler) noexcept(
        std::is_nothrow_move_constructible_v<TargetStorage>) requires k_has_target :
        m_timed_p(std::addressof(timed)), m_target(std::move(target_scheduler)) {}
    TimedSchedulerHandle(const TimedSchedulerHandle &) noexcept = default;
    TimedSchedulerHandle(TimedSchedulerHandle &&) noexcept = default;
    TimedSchedulerHandle & operator=(const TimedSchedulerHandle &) noexcept = default;
    TimedSchedulerHandle & operator=(TimedSchedulerHandle &&) noexcept = default;
    bool operator==(const TimedSchedulerHandle &) const noexcept = default;
public:
    constexpr exec::forward_progress_guarantee query(exec::get_forward_progress_guarantee_t) const noexcept
    { return exec::forward_progress_guarantee::weakly_parallel; }
    clock_t::time_point now() const noexcept { return clock_t::now(); }
    auto schedule() const noexcept
    {
        if constexpr (k_has_target) { return m_target.schedule(); }
        else { return this->schedule_at(clock_t::time_point::min()); }
    }
    timed_sender_t schedule_at(clock_t::time_point deadline) const noexcept
    {
        if constexpr (k_has_target) { return timed_sender_t {*m_timed_p, deadline, m_target}; }
        else { return timed_sender_t {*m_timed_p, deadline, *this}; }
    }
    timed_sender_t schedule_after(typename clock_t::duration delay) const noexcept
    {
        using duration_t = typename clock_t::duration;
        using time_point_t = typename clock_t::time_point;
        if (delay <= duration_t::zero()) { return this->schedule_at(time_point_t::min()); }
        constexpr auto latest = time_point_t::max() - duration_t {1};
        const auto current = clock_t::now();
        if (current > latest - delay) { return this->schedule_at(latest); }
        return this->schedule_at(current + delay);
    }
private:
    Backend * m_timed_p;
    LCF_ASYNC_NO_UNIQUE_ADDRESS TargetStorage m_target {};
};

} // namespace lcf::async
