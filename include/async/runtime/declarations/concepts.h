#pragma once

#include <async/config/macros.h>
#include <async/core/driver/declarations/structs.h>
#include <async/core/executable/AnyExecutableRef.h>
#include <async/core/worker/thread/declarations/concepts.h>
#include <async/queue/declarations/concepts.h>
#include <async/runtime/declarations/structs.h>
#include <async/runtime/handle/EventBehaviorHandle.h>
#include <async/runtime/handle/OperationSpawnHandle.h>
#include <async/runtime/scheduling/SchedulingRecord.h>

#include <concepts>
#include <memory_resource>
#include <system_error>
#include <type_traits>

namespace lcf::async::details {

template <typename Behavior, typename... Arguments>
concept event_behavior_start_c = requires(Behavior & behavior, Arguments &... arguments) {
    { behavior.start(arguments...) } noexcept -> std::same_as<std::error_code>;
};

template <typename Behavior, typename... Arguments>
concept event_behavior_drive_c = requires(Behavior & behavior, Arguments &... arguments) {
    { behavior.driveOne(arguments...) } noexcept -> std::same_as<StepReport>;
};

template <typename Behavior, typename... Arguments>
concept event_behavior_stop_c = requires(Behavior & behavior, Arguments &... arguments) {
    { behavior.requestStop(arguments...) } noexcept -> std::same_as<void>;
};

template <typename Queue, typename Event>
concept event_ready_queue_c = std::is_nothrow_default_constructible_v<Queue>
    and requires(Queue & queue, const Queue & const_queue, Event & event) {
        { const_queue.isEmpty() } noexcept -> std::same_as<bool>;
        { queue.pushBack(event) } noexcept -> std::same_as<void>;
        { queue.pop() } noexcept -> std::same_as<Event *>;
    };

template <typename Heap, typename Event>
concept event_timer_heap_c = std::is_nothrow_default_constructible_v<Heap> and std::is_nothrow_move_assignable_v<Heap>
    and requires(Heap & heap, const Heap & const_heap, Event & event, std::size_t capacity, std::pmr::memory_resource * resource_p) {
        { Heap(capacity, {resource_p}) } -> std::same_as<Heap>;
        { Heap::npos } -> std::convertible_to<std::size_t>;
        { Heap::get_storage_requirements(capacity) } noexcept -> std::same_as<StorageRequirements>;
        { const_heap.top() } noexcept -> std::convertible_to<const Event *>;
        { heap.pop() } noexcept -> std::same_as<Event *>;
        { heap.erase(event) } noexcept -> std::same_as<void>;
        { heap.insert_or_update(event) } noexcept -> std::same_as<std::error_code>;
    };

template <typename Queue, typename Record>
concept operation_queue_c = std::default_initializable<Queue>
    and queue_c<Queue>
    and Queue::k_supports_multiple_producers
    and Queue::k_supports_multiple_consumers
    and std::same_as<typename Queue::value_t, Record>;

} // namespace lcf::async::details

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Behavior>
concept event_behavior_c = (details::event_behavior_start_c<Behavior>
        or details::event_behavior_start_c<Behavior, EventBehaviorHandle>)
    and (details::event_behavior_drive_c<Behavior>
        or details::event_behavior_drive_c<Behavior, EventBehaviorHandle>
        or details::event_behavior_drive_c<Behavior, OperationSpawnHandle>
        or details::event_behavior_drive_c<Behavior, EventBehaviorHandle, OperationSpawnHandle>);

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

template <typename Source>
concept bound_event_source_c = requires(Source & source, EventBehaviorHandle behavior_handle) {
    { source.driveOne(behavior_handle) } noexcept -> std::same_as<StepReport>;
};

template <typename ThreadHandle, template <typename> typename SubmissionQueue, template <typename> typename ExecutionQueue>
concept operation_context_components_c = join_handle_c<ThreadHandle>
    and std::default_initializable<ThreadHandle>
    and std::assignable_from<ThreadHandle &, ThreadHandle>
    and details::operation_queue_c<SubmissionQueue<SchedulingRecord<AnyExecutableRef>>, SchedulingRecord<AnyExecutableRef>>
    and details::operation_queue_c<ExecutionQueue<SchedulingRecord<AnyExecutableRef>>, SchedulingRecord<AnyExecutableRef>>;

} // namespace lcf::async
