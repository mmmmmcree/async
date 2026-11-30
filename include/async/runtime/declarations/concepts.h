#pragma once

#include <async/config/macros.h>
#include <async/core/executable/AnyExecutableRef.h>
#include <async/core/worker/thread/declarations/concepts.h>
#include <async/queue/declarations/concepts.h>
#include <async/runtime/scheduling/SchedulingRecord.h>

#include <concepts>
#include <system_error>

namespace lcf::async::details {

template <typename Queue, typename Record>
concept operation_queue_c = std::default_initializable<Queue>
    and queue_c<Queue>
    and Queue::k_supports_multiple_producers
    and Queue::k_supports_multiple_consumers
    and std::same_as<typename Queue::value_t, Record>;

struct EarlierDeadline
{
    template <typename Record>
    bool operator()(const Record & left, const Record & right) const noexcept
    { return left.getDeadline() < right.getDeadline(); }
};

template <template <typename, typename> typename TimedQueue>
concept runtime_timed_queue_c = intrusive_ordered_queue_c<
    TimedQueue<TimedSchedulingRecord<AnyExecutableRef, TimedQueue>, EarlierDeadline>,
    TimedSchedulingRecord<AnyExecutableRef, TimedQueue>>;

template <typename Coordinator>
concept activity_coordinator_c = requires(Coordinator & coordinator) {
    { coordinator.tryAcquireActivity() } noexcept -> std::same_as<bool>;
    { coordinator.complete() } noexcept -> std::same_as<void>;
};

} // namespace lcf::async::details

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Context>
concept guardable_context_c = requires(Context & context, const Context & const_context) {
    { const_context.isIdle() } noexcept -> std::same_as<bool>;
    { const_context.isStopped() } noexcept -> std::same_as<bool>;
    { context.requestStop() } noexcept -> std::same_as<void>;
    { context.drain() } noexcept -> std::same_as<std::error_code>;
};

template <typename WaitQueryable>
concept wait_queryable_c = requires(const WaitQueryable & wait_queryable) {
    { wait_queryable.canWait() } noexcept -> std::same_as<bool>;
};

template <
    typename ThreadHandle,
    template <typename> typename SubmissionQueue,
    template <typename> typename ExecutionQueue,
    template <typename, typename> typename TimedQueue>
concept runtime_context_components_c = join_handle_c<ThreadHandle>
    and std::default_initializable<ThreadHandle>
    and std::assignable_from<ThreadHandle &, ThreadHandle>
    and details::operation_queue_c<SubmissionQueue<SchedulingRecord<AnyExecutableRef>>, SchedulingRecord<AnyExecutableRef>>
    and details::operation_queue_c<ExecutionQueue<SchedulingRecord<AnyExecutableRef>>, SchedulingRecord<AnyExecutableRef>>
    and details::runtime_timed_queue_c<TimedQueue>;

} // namespace lcf::async
