#pragma once

#include <async/core/declarations/constructible.h>
#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/protocol.h>
#include <async/runtime/scheduling/declarations/concepts.h>

#include <system_error>
#include <utility>

namespace lcf::async::details {

using ScheduleCompletions = protocols::completion_signatures<
    exec::set_value_t(), exec::set_error_t(std::error_code), exec::set_stopped_t()>;

template <typename Scheduler>
struct CompletionSchedulerEnv
{
    Scheduler m_scheduler;
    Scheduler query(exec::get_completion_scheduler_t<exec::set_value_t>) const noexcept { return m_scheduler; }
};

template <typename Receiver>
void complete_or_stop(Receiver & receiver) noexcept
{
    if (exec::get_stop_token(exec::get_env(receiver)).stop_requested()) {
        exec::set_stopped(std::move(receiver));
        return;
    }
    exec::set_value(std::move(receiver));
}

template <typename Receiver>
void complete_error_or_stopped(Receiver & receiver, std::error_code ec) noexcept
{
    if (ec == std::errc::operation_canceled) { exec::set_stopped(std::move(receiver)); }
    else { exec::set_error(std::move(receiver), ec); }
}

template <record_scheduler_c Scheduler, receiver_of_c<ScheduleCompletions> Receiver>
class ScheduleOperation
{
    using Executable = typename Scheduler::executable_t;
    using Record = typename Scheduler::record_t;
private:
    static void cancel(void * state_p) noexcept
    { exec::set_stopped(std::move(static_cast<ScheduleOperation *>(state_p)->m_receiver)); }
    static void execute(void * state_p) noexcept
    { complete_or_stop(static_cast<ScheduleOperation *>(state_p)->m_receiver); }
public:
    using operation_state_concept = protocols::operation_state_t;
public:
    ~ScheduleOperation() noexcept = default;
    ScheduleOperation() = delete;
    ScheduleOperation(Scheduler scheduler_handle, Receiver receiver) noexcept(
        all_nothrow_move_constructible_c<Scheduler, Receiver> and nothrow_constructible_from_c<Record, Executable &>) :
        m_scheduler_handle(std::move(scheduler_handle)), m_receiver(std::move(receiver)),
        m_executable(this, &execute, &cancel), m_record(m_executable) {}
    ScheduleOperation(const ScheduleOperation &) = delete;
    ScheduleOperation(ScheduleOperation &&) = delete;
    ScheduleOperation & operator=(const ScheduleOperation &) = delete;
    ScheduleOperation & operator=(ScheduleOperation &&) = delete;
public:
    void start() & noexcept
    {
        if (const auto ec = m_scheduler_handle.submit(m_record); ec) {
            complete_error_or_stopped(m_receiver, ec);
        }
    }
private:
    Scheduler m_scheduler_handle;
    Receiver m_receiver;
    Executable m_executable;
    Record m_record;
};

} // namespace lcf::async::details
