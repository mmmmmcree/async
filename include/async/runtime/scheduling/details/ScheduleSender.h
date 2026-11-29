#pragma once

#include <async/runtime/scheduling/details/ScheduleOperation.h>

namespace lcf::async::details {

template <typename SchedulerHandle>
class ScheduleSender
{
    class Environment
    {
    public:
        ~Environment() noexcept = default;
        Environment() = delete;
        explicit Environment(SchedulerHandle scheduler_handle) noexcept(std::is_nothrow_move_constructible_v<SchedulerHandle>) :
            m_scheduler_handle(std::move(scheduler_handle)) {}
        Environment(const Environment &) = default;
        Environment(Environment &&) = default;
        Environment & operator=(const Environment &) = default;
        Environment & operator=(Environment &&) = default;
    public:
        SchedulerHandle query(exec::get_completion_scheduler_t<exec::set_value_t>) const noexcept { return m_scheduler_handle; }
    private:
        SchedulerHandle m_scheduler_handle;
    };
public:
    using sender_concept = protocols::sender_t;
    using completion_signatures = ScheduleCompletions;
public:
    ~ScheduleSender() noexcept = default;
    ScheduleSender() = delete;
    explicit ScheduleSender(SchedulerHandle scheduler_handle) noexcept(std::is_nothrow_move_constructible_v<SchedulerHandle>) :
        m_scheduler_handle(std::move(scheduler_handle)) {}
    ScheduleSender(const ScheduleSender &) = default;
    ScheduleSender(ScheduleSender &&) = default;
    ScheduleSender & operator=(const ScheduleSender &) = default;
    ScheduleSender & operator=(ScheduleSender &&) = default;
public:
    Environment get_env() const noexcept { return Environment {m_scheduler_handle}; }
    template <receiver_of_c<ScheduleCompletions> Receiver>
    ScheduleOperation<SchedulerHandle, Receiver> connect(Receiver receiver) const noexcept(
        std::is_nothrow_constructible_v<ScheduleOperation<SchedulerHandle, Receiver>, SchedulerHandle, Receiver>)
    { return ScheduleOperation<SchedulerHandle, Receiver> {m_scheduler_handle, std::move(receiver)}; }
private:
    SchedulerHandle m_scheduler_handle;
};

} // namespace lcf::async::details
