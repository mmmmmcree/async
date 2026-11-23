#pragma once

#include <async/runtime/scheduling/declarations/concepts.h>
#include <async/core/declarations/constructible.h>
#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/protocol.h>

#include <utility>

namespace lcf::async::details {

using ScheduleCompletions = protocols::completion_signatures<
    exec::set_value_t(), exec::set_error_t(std::error_code), exec::set_stopped_t()>;

template <typename SchedulerHandle, receiver_of_c<ScheduleCompletions> Receiver>
class ScheduleOperation
{
    using Executable = typename SchedulerHandle::executable_t;
    using Record = typename SchedulerHandle::record_t;
private:
    static void cancel(void * pointer) noexcept
    {
        ScheduleOperation & operation = *static_cast<ScheduleOperation *>(pointer);
        exec::set_stopped(std::move(operation.m_receiver));
    }
    static void execute(void * pointer) noexcept
    {
        ScheduleOperation & operation = *static_cast<ScheduleOperation *>(pointer);
        if (exec::get_stop_token(exec::get_env(operation.m_receiver)).stop_requested()) { cancel(pointer); return; }
        exec::set_value(std::move(operation.m_receiver));
    }
public:
    using operation_state_concept = protocols::operation_state_t;
public:
    ~ScheduleOperation() noexcept = default;
    ScheduleOperation() = delete;
    ScheduleOperation(SchedulerHandle scheduler_handle, Receiver receiver) noexcept(all_nothrow_move_constructible_c<SchedulerHandle, Receiver>) :
        m_scheduler_handle(std::move(scheduler_handle)), m_receiver(std::move(receiver)),
        m_executable(this, &execute, &cancel), m_record(m_executable) {}
    ScheduleOperation(const ScheduleOperation &) = delete;
    ScheduleOperation(ScheduleOperation &&) = delete;
    ScheduleOperation & operator=(const ScheduleOperation &) = delete;
    ScheduleOperation & operator=(ScheduleOperation &&) = delete;
public:
    void start() & noexcept
    {
        const auto ec = m_scheduler_handle.submit(m_record);
        if (not ec) { return; }
        if (ec == std::errc::operation_canceled) { cancel(this); }
        else { exec::set_error(std::move(m_receiver), ec); }
    }
private:
    SchedulerHandle m_scheduler_handle;
    Receiver m_receiver;
    Executable m_executable;
    Record m_record;
};

} // namespace lcf::async::details
