#pragma once

#include <async/runtime/scheduling/details/ScheduleOperation.h>

#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <typename SchedulerHandle>
class ScheduleSender
{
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
    CompletionSchedulerEnv<SchedulerHandle> get_env() const noexcept { return {m_scheduler_handle}; }
    template <receiver_of_c<ScheduleCompletions> Receiver>
    ScheduleOperation<SchedulerHandle, Receiver> connect(Receiver receiver) const noexcept(
        std::is_nothrow_constructible_v<ScheduleOperation<SchedulerHandle, Receiver>, SchedulerHandle, Receiver>)
    { return ScheduleOperation<SchedulerHandle, Receiver> {m_scheduler_handle, std::move(receiver)}; }
private:
    SchedulerHandle m_scheduler_handle;
};

} // namespace lcf::async::details
