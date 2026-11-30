#pragma once

#include <async/runtime/scheduling/details/ScheduleAtOperation.h>

#include <memory>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <timed_backend_c Backend, optional_record_scheduler_c TargetScheduler, typename CompletionScheduler>
class ScheduleAtSender
{
    using clock_t = typename Backend::clock_t;
    using time_point_t = typename clock_t::time_point;
public:
    using sender_concept = protocols::sender_t;
    using completion_signatures = ScheduleCompletions;
public:
    ~ScheduleAtSender() noexcept = default;
    ScheduleAtSender() = delete;
    ScheduleAtSender(Backend & timed, time_point_t deadline, CompletionScheduler completion_scheduler) noexcept(
        std::is_nothrow_move_constructible_v<CompletionScheduler>) :
        m_timed_p(std::addressof(timed)), m_deadline(deadline), m_completion_scheduler(std::move(completion_scheduler)) {}
    ScheduleAtSender(const ScheduleAtSender &) = default;
    ScheduleAtSender(ScheduleAtSender &&) = default;
    ScheduleAtSender & operator=(const ScheduleAtSender &) = default;
    ScheduleAtSender & operator=(ScheduleAtSender &&) = default;
public:
    CompletionSchedulerEnv<CompletionScheduler> get_env() const noexcept { return {m_completion_scheduler}; }
    template <receiver_of_c<ScheduleCompletions> Receiver>
    ScheduleAtOperation<Backend, TargetScheduler, Receiver> connect(Receiver receiver) const noexcept(
        std::is_nothrow_constructible_v<ScheduleAtOperation<Backend, TargetScheduler, Receiver>,
            Backend &, time_point_t, const CompletionScheduler &, Receiver>)
    { return ScheduleAtOperation<Backend, TargetScheduler, Receiver> {*m_timed_p, m_deadline, m_completion_scheduler, std::move(receiver)}; }
private:
    Backend * m_timed_p;
    time_point_t m_deadline;
    CompletionScheduler m_completion_scheduler;
};

} // namespace lcf::async::details
