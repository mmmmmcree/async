#pragma once

#include <async/config/macros.h>
#include <async/core/driver/declarations/concepts.h>
#include <async/core/driver/dispatcher/declarations/concepts.h>
#include <async/core/driver/executor/declarations/concepts.h>
#include <async/core/notify/SignalNotifier.h>
#include <async/core/notify/declarations/concepts.h>
#include <async/core/policy/RoundRobin.h>
#include <async/core/policy/WeightedPriority.h>
#include <async/core/sink/declarations/concepts.h>
#include <async/core/worker/thread/declarations/concepts.h>
#include <async/queue/declarations/concepts.h>
#include <async/runtime/EventBehaviorHandle.h>
#include <async/runtime/SpawnHandle.h>
#include <async/runtime/declarations/structs.h>
#include <async/runtime/details/ContextCoordinator.h>
#include <async/runtime/details/ContextSignal.h>
#include <async/runtime/details/sink/DispatchRequestSink.h>
#include <async/runtime/details/sink/TrackedCompletionSink.h>
#include <async/runtime/details/stream/DispatchRequestStream.h>
#include <async/runtime/details/stream/PriorityStream.h>
#include <async/runtime/details/stream/WorkStealingStream.h>
#include <async/runtime/scheduling/declarations/concepts.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <memory_resource>
#include <type_traits>

namespace lcf::async::details {

template <typename Behavior, typename... Arguments>
concept event_behavior_start_c = requires(Behavior & behavior, EventBehaviorHandle behavior_handle, Arguments &... arguments) {
    { behavior.start(behavior_handle, arguments...) } noexcept -> std::same_as<std::error_code>;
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

template <typename Queue>
using ContextRequestBand = DispatchRequestStream<Queue, policy::RoundRobin, policy::RoundRobin>;
template <typename Queue>
using ContextExecutionBand = WorkStealingStream<Queue, policy::RoundRobin>;
template <typename Band>
using ContextPriorityStream = PriorityStream<Band, policy::WeightedPriority<4, 2, 1>>;
template <typename Target>
using ContextDispatchSink = DispatchRequestSink<Target, policy::RoundRobin>;

// Substitute the component factories before checking their protocols and connections.
template <typename Components, typename Signal,
    typename Record = typename Components::record_t,
    typename Notifier = notify::SignalNotifier<Signal>,
    typename SubmissionQueue = typename Components::submission_queue_t,
    typename ExecutionQueue = typename Components::execution_queue_t,
    typename Submission = typename Components::template submission_sink_t<SubmissionQueue, Notifier>,
    typename Target = typename Components::template submission_sink_t<ExecutionQueue, Notifier>,
    typename RequestStream = ContextPriorityStream<ContextRequestBand<SubmissionQueue>>,
    typename ExecutionStream = ContextPriorityStream<ContextExecutionBand<ExecutionQueue>>,
    typename DispatchSink = ContextDispatchSink<Target>,
    typename ExecuteSink = typename Components::template execute_sink_t<Record>,
    typename CancelSink = typename Components::template cancel_sink_t<Record>,
    typename Dispatcher = typename Components::template dispatcher_t<RequestStream, DispatchSink>,
    typename Completion = TrackedCompletionSink<ExecuteSink, ContextCoordinator<Signal>>,
    typename Executor = typename Components::template executor_t<ExecutionStream, Completion>>
concept operation_context_component_assembly_c = requires(Submission & submission, Target & target, Priority priority) {
    requires std::default_initializable<SubmissionQueue> and std::default_initializable<ExecutionQueue>;
    requires queue_c<SubmissionQueue> and queue_c<ExecutionQueue>;
    requires SubmissionQueue::k_supports_multiple_producers and SubmissionQueue::k_supports_multiple_consumers;
    requires ExecutionQueue::k_supports_multiple_producers and ExecutionQueue::k_supports_multiple_consumers;
    requires std::same_as<typename SubmissionQueue::value_t, Record> and std::same_as<typename ExecutionQueue::value_t, Record>;
    requires rejecting_sink_c<Submission> and rejecting_sink_c<Target>;
    requires std::same_as<typename Submission::value_t, Record> and std::same_as<typename Target::value_t, Record>;
    requires std::constructible_from<Submission, Notifier> and std::constructible_from<Target, Notifier>;
    { submission.getQueue(priority) } noexcept -> std::same_as<SubmissionQueue &>;
    { target.getQueue(priority) } noexcept -> std::same_as<ExecutionQueue &>;
    requires sink_c<ExecuteSink> and (not rejecting_sink_c<ExecuteSink>);
    requires sink_c<CancelSink> and (not rejecting_sink_c<CancelSink>);
    requires std::same_as<typename ExecuteSink::value_t, Record> and std::same_as<typename CancelSink::value_t, Record>;
    requires std::default_initializable<ExecuteSink> and std::default_initializable<CancelSink>;
    requires std::move_constructible<ExecuteSink> and std::move_constructible<CancelSink>;
    requires request_dispatcher_c<Dispatcher> and std::constructible_from<Dispatcher, RequestStream &, DispatchSink>;
    requires work_executor_c<Executor> and std::constructible_from<Executor, ExecutionStream &, Completion>;
};

} // namespace lcf::async::details

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Behavior>
concept event_behavior_c = driver_c<Behavior>
    and (details::event_behavior_start_c<Behavior> or details::event_behavior_start_c<Behavior, SpawnHandle>)
    and requires(Behavior & behavior) {
        { behavior.requestStop() } noexcept -> std::same_as<void>;
    };

template <typename ExecutionPort>
concept execution_port_c = requires(ExecutionPort & port) {
    { port.executeOne() } noexcept -> std::same_as<ExecutionReport>;
};

template <typename Components>
concept operation_context_components_c = requires {
    typename Components::thread_handle_t;
    requires join_handle_c<typename Components::thread_handle_t>;
    requires std::default_initializable<typename Components::thread_handle_t>;
    requires std::assignable_from<typename Components::thread_handle_t &, typename Components::thread_handle_t>;
    typename Components::executable_t;
    typename Components::record_t;
    requires callback_executable_c<typename Components::executable_t>;
    requires scheduling_record_c<typename Components::record_t>;
    requires std::same_as<typename Components::executable_t, typename Components::record_t::executable_t>;
    requires std::constructible_from<typename Components::record_t, typename Components::executable_t &>;
    requires details::operation_context_component_assembly_c<Components, details::ContextSignal>;
};

} // namespace lcf::async
