#pragma once

#include <async/core/context/details/ContextCoordinator.h>
#include <async/core/context/details/sink/TrackedCompletionSink.h>
#include <async/core/context/details/sink/DispatchRequestSink.h>
#include <async/core/context/details/stream/DispatchRequestStream.h>
#include <async/core/context/details/stream/PriorityStream.h>
#include <async/core/context/details/stream/WorkStealingStream.h>
#include <async/core/driver/dispatcher/declarations/concepts.h>
#include <async/core/notify/EventPumpSignal.h>
#include <async/core/notify/SemaphoreEvent.h>
#include <async/core/notify/SignalNotifier.h>
#include <async/core/notify/declarations/concepts.h>
#include <async/core/policy/RoundRobin.h>
#include <async/core/policy/WeightedPriority.h>
#include <async/core/queue/declarations/concepts.h>
#include <async/core/scheduling/declarations/concepts.h>
#include <async/core/scheduling/declarations/enums.h>
#include <async/core/sink/declarations/concepts.h>
#include <async/core/worker/thread/declarations/concepts.h>

#include <span>
#include <type_traits>

namespace lcf::async::details {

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
concept context_component_assembly_c = requires(Submission & submission, Target & target, Priority priority) {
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

template <typename Components, typename Pump = notify::SemaphoreEvent>
concept context_components_c = (not std::is_rvalue_reference_v<Pump>)
    and notify::event_pump_c<std::remove_reference_t<Pump>> and requires {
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
    requires details::context_component_assembly_c<Components, notify::EventPumpSignal<std::remove_reference_t<Pump>>>;
};

} // namespace lcf::async
