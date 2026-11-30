#pragma once

#include <async/config/macros.h>
#include <async/core/declarations/constructible.h>
#include <async/core/executable/AnyExecutableRef.h>
#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/execution/scope.h>
#include <async/protocol.h>
#include <async/runtime/details/OperationStopBox.h>
#include <async/runtime/scheduling/declarations/concepts.h>
#include <async/runtime/scheduling/details/ScheduleOperation.h>

#include <memory>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <optional_record_scheduler_c TargetScheduler>
struct TargetSchedulePayload
{
    using Executable = typename TargetScheduler::executable_t;
    using Record = typename TargetScheduler::record_t;

    TargetScheduler m_scheduler;
    Executable m_executable;
    Record m_record;

    TargetSchedulePayload(TargetScheduler scheduler, void * state_p,
        void (*execute_f)(void *) noexcept, void (*cancel_f)(void *) noexcept) noexcept(
        std::is_nothrow_move_constructible_v<TargetScheduler> and nothrow_constructible_from_c<Record, Executable &>) :
        m_scheduler(std::move(scheduler)),
        m_executable(state_p, execute_f, cancel_f),
        m_record(m_executable) {}

    template <typename Receiver>
    void onTimedFire(Receiver & receiver) noexcept
    {
        if (const auto ec = m_scheduler.submit(m_record); ec) {
            complete_error_or_stopped(receiver, ec);
        }
    }
};

template <>
struct TargetSchedulePayload<void>
{
    template <typename Ignored>
    TargetSchedulePayload(const Ignored &, void *, void (*)(void *) noexcept, void (*)(void *) noexcept) noexcept {}

    template <typename Receiver>
    void onTimedFire(Receiver & receiver) noexcept { complete_or_stop(receiver); }
};

template <timed_backend_c Backend, optional_record_scheduler_c TargetScheduler, receiver_of_c<ScheduleCompletions> Receiver>
class ScheduleAtOperation
{
    using Record = typename Backend::record_t;
    using clock_t = typename Backend::clock_t;
    using time_point_t = typename clock_t::time_point;
    using StopToken = std::remove_cvref_t<exec::stop_token_of_t<exec::env_of_t<Receiver>>>;
    using StopBox = OperationStopBox<StopToken, ScheduleAtOperation>;
    using Payload = TargetSchedulePayload<TargetScheduler>;
    friend StopBox;
private:
    static void on_timed_fire(void * state_p) noexcept
    {
        auto & self = *static_cast<ScheduleAtOperation *>(state_p);
        self.m_stop_box.reset();
        self.m_target.onTimedFire(self.m_receiver);
    }
    static void on_execute(void * state_p) noexcept
    { complete_or_stop(static_cast<ScheduleAtOperation *>(state_p)->m_receiver); }
    static void on_cancel(void * state_p) noexcept
    {
        auto & self = *static_cast<ScheduleAtOperation *>(state_p);
        self.m_stop_box.reset();
        exec::set_stopped(std::move(self.m_receiver));
    }
    void onStop() noexcept
    {
        if (m_timed_p->cancel(m_timed_record)) {
            exec::set_stopped(std::move(m_receiver));
        }
    }
public:
    using operation_state_concept = protocols::operation_state_t;
public:
    ~ScheduleAtOperation() noexcept = default;
    ScheduleAtOperation() = delete;
    template <typename TargetArg>
    ScheduleAtOperation(Backend & timed, time_point_t deadline, TargetArg && target, Receiver receiver) noexcept(
        std::is_nothrow_move_constructible_v<Receiver>
        and nothrow_constructible_from_c<Record, AnyExecutableRef &, time_point_t>
        and nothrow_constructible_from_c<Payload, TargetArg &&, void *, void (*)(void *) noexcept, void (*)(void *) noexcept>) :
        m_timed_p(std::addressof(timed)),
        m_receiver(std::move(receiver)),
        m_timed_executable(this, &on_timed_fire, &on_cancel),
        m_timed_record(m_timed_executable, deadline),
        m_target(std::forward<TargetArg>(target), this, &on_execute, &on_cancel) {}
    ScheduleAtOperation(const ScheduleAtOperation &) = delete;
    ScheduleAtOperation(ScheduleAtOperation &&) = delete;
    ScheduleAtOperation & operator=(const ScheduleAtOperation &) = delete;
    ScheduleAtOperation & operator=(ScheduleAtOperation &&) = delete;
public:
    void start() & noexcept
    {
        const auto stop_token = exec::get_stop_token(exec::get_env(m_receiver));
        m_stop_box.activate(stop_token, this);
        if (const auto ec = m_timed_p->schedule(m_timed_record, stop_token); ec) {
            m_stop_box.reset();
            complete_error_or_stopped(m_receiver, ec);
        }
    }
private:
    Backend * m_timed_p;
    Receiver m_receiver;
    AnyExecutableRef m_timed_executable;
    Record m_timed_record;
    LCF_ASYNC_NO_UNIQUE_ADDRESS Payload m_target;
    LCF_ASYNC_NO_UNIQUE_ADDRESS StopBox m_stop_box {};
};

} // namespace lcf::async::details
