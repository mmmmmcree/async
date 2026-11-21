#pragma once

#include <async/core/context/ContextInfo.h>
#include <async/core/context/declarations/concepts.h>
#include <async/core/context/details/ContextTracking.h>
#include <async/core/declarations/structs.h>
#include <async/core/details/containers/FixedCapacityList.h>
#include <async/core/queue/utils/drain.h>
#include <async/core/scheduling/declarations/enums.h>
#include <async/core/stream/utils/pull_all.h>

#include <algorithm>
#include <array>

namespace lcf::async::details {

template <context_components_c Components, typename Coordinator, notify::notifier_c Notifier>
class ContextResources
{
    using Record = typename Components::record_t;
    using SubmissionQueue = typename Components::submission_queue_t;
    using ExecutionQueue = typename Components::execution_queue_t;
    using Submission = typename Components::template submission_sink_t<SubmissionQueue, Notifier>;
    using ExecutionTarget = typename Components::template submission_sink_t<ExecutionQueue, Notifier>;
    using DispatchSink = ContextDispatchSink<ExecutionTarget>;
    using RequestBand = ContextRequestBand<SubmissionQueue>;
    using RequestStream = ContextPriorityStream<RequestBand>;
    using ExecutionBand = ContextExecutionBand<ExecutionQueue>;
    using ExecutionStream = ContextPriorityStream<ExecutionBand>;
    using Execute = typename Components::template execute_sink_t<Record>;
    using Cancel = typename Components::template cancel_sink_t<Record>;
    using Completion = CompletionTracker<Execute, Coordinator>;
    using Executor = typename Components::template executor_t<ExecutionStream, Completion>;
    using Dispatcher = typename Components::template dispatcher_t<RequestStream, DispatchSink>;
    struct StorageCounts
    {
        std::size_t m_ports;
        std::size_t m_shared_targets;
        std::size_t m_dispatchers;
        std::size_t m_scheduler_targets;

        std::size_t getRequestInputCount() const noexcept
        { return (m_ports + m_dispatchers) * k_priority_count; }
        std::size_t getExecutionInputCount() const noexcept
        { return (m_ports + m_shared_targets) * k_priority_count; }
        std::size_t getExecutorCount() const noexcept { return m_shared_targets + 1 + m_ports; }
    };
    static StorageCounts get_storage_counts(const ContextInfo & info) noexcept
    {
        return {info.getPortPriorities().size(), std::max<std::size_t>(info.getWorkerCount(), 1),
            info.getDispatcherCount(), info.getTargets().size()};
    }
public:
    using admission_t = SubmissionGate<Submission, Coordinator>;
private:
    class SubmissionEndpoint
    {
    public:
        ~SubmissionEndpoint() noexcept = default;
        SubmissionEndpoint(Coordinator & coordinator, Notifier notifier) :
            m_sink(notifier), m_admission(m_sink, coordinator) {}
        SubmissionEndpoint(const SubmissionEndpoint &) = delete;
        SubmissionEndpoint(SubmissionEndpoint &&) = delete;
        SubmissionEndpoint & operator=(const SubmissionEndpoint &) = delete;
        SubmissionEndpoint & operator=(SubmissionEndpoint &&) = delete;
    public:
        SubmissionQueue & getQueue(Priority priority) noexcept { return m_sink.getQueue(priority); }
        admission_t & getAdmission() noexcept { return m_admission; }
    private:
        Submission m_sink;
        admission_t m_admission;
    };

    class ExecutionComponent
    {
    public:
        ~ExecutionComponent() noexcept = default;
        ExecutionComponent(std::span<ExecutionQueue *> queues, std::size_t count,
            std::size_t local, Coordinator & coordinator) :
            m_bands {ExecutionBand {queues.subspan(0, count), local}, ExecutionBand {queues.subspan(count, count), local},
                ExecutionBand {queues.subspan(2 * count, count), local}},
            m_stream(m_bands), m_executor(m_stream, Completion {Execute {}, coordinator}) {}
        ExecutionComponent(const ExecutionComponent &) = delete;
        ExecutionComponent(ExecutionComponent &&) = delete;
        ExecutionComponent & operator=(const ExecutionComponent &) = delete;
        ExecutionComponent & operator=(ExecutionComponent &&) = delete;
    public:
        ExecutionReport executeOne() noexcept { return m_executor.executeOne(); }
    private:
        std::array<ExecutionBand, k_priority_count> m_bands;
        ExecutionStream m_stream;
        Executor m_executor;
    };

    class DispatchComponent
    {
    public:
        ~DispatchComponent() noexcept = default;
        DispatchComponent(std::span<SubmissionQueue *> inputs, std::size_t count,
            std::span<ExecutionTarget *> targets, std::span<ExecutionTarget> shared_targets) :
            m_bands {RequestBand {inputs.subspan(0, count)}, RequestBand {inputs.subspan(count, count)},
                RequestBand {inputs.subspan(2 * count, count)}},
            m_stream(m_bands), m_dispatcher(m_stream, DispatchSink {targets, shared_targets}) {}
        DispatchComponent(const DispatchComponent &) = delete;
        DispatchComponent(DispatchComponent &&) = delete;
        DispatchComponent & operator=(const DispatchComponent &) = delete;
        DispatchComponent & operator=(DispatchComponent &&) = delete;
    public:
        DispatchReport dispatchOne() noexcept { return m_dispatcher.dispatchOne(); }
        void cancel(Coordinator & coordinator) noexcept
        {
            CompletionTracker<Cancel, Coordinator> sink {Cancel {}, coordinator};
            std::ranges::for_each(utils::pull_all(m_stream), [&sink](Record & record) noexcept { sink.receive(record); });
        }
    private:
        std::array<RequestBand, k_priority_count> m_bands;
        RequestStream m_stream;
        Dispatcher m_dispatcher;
    };
public:
    using execution_t = ExecutionComponent;
    using dispatcher_t = DispatchComponent;
    using record_t = Record;
public:
    static StorageRequirements get_storage_requirements(const ContextInfo & info) noexcept
    {
        const auto counts = get_storage_counts(info);
        return StorageRequirements::for_type<SubmissionEndpoint>(counts.m_ports + 1)
            + StorageRequirements::for_type<ExecutionTarget>(counts.m_ports)
            + StorageRequirements::for_type<ExecutionTarget>(counts.m_shared_targets)
            + StorageRequirements::for_type<SubmissionQueue *>(counts.getRequestInputCount())
            + StorageRequirements::for_type<ExecutionQueue *>(counts.getExecutionInputCount())
            + StorageRequirements::for_type<ExecutionTarget *>(counts.m_scheduler_targets)
            + StorageRequirements::for_type<DispatchComponent>(counts.m_dispatchers)
            + StorageRequirements::for_type<ExecutionComponent>(counts.getExecutorCount());
    }
public:
    ~ContextResources() noexcept = default;
    ContextResources() noexcept = default;
    ContextResources(const ContextResources &) = delete;
    ContextResources(ContextResources &&) = delete;
    ContextResources & operator=(const ContextResources &) = delete;
    ContextResources & operator=(ContextResources &&) = delete;
public:
    void create(const ContextInfo & info, Coordinator & coordinator, Notifier notifier)
    {
        const auto counts = get_storage_counts(info);
        const auto ports = counts.m_ports;
        const auto shared = counts.m_shared_targets;
        auto * resource_p = &info.getRuntimeMemoryResource();
        m_submissions = {ports + 1, {resource_p}};
        m_local_targets = {ports, {resource_p}};
        m_shared_targets = {shared, {resource_p}};
        m_request_inputs = {counts.getRequestInputCount(), {resource_p}};
        m_execution_inputs = {counts.getExecutionInputCount(), {resource_p}};
        m_scheduler_targets = {counts.m_scheduler_targets, {resource_p}};
        m_dispatchers = {counts.m_dispatchers, {resource_p}};
        m_executors = {counts.getExecutorCount(), {resource_p}};

        for (std::size_t i = 0; i <= ports; ++i) { m_submissions.emplace_back(coordinator, notifier); }
        for (std::size_t i = 0; i < ports; ++i) { m_local_targets.emplace_back(notifier); }
        for (std::size_t i = 0; i < shared; ++i) { m_shared_targets.emplace_back(notifier); }
        for (const auto & [is_shared, port] : info.getTargets()) {
            m_scheduler_targets.emplace_back(is_shared ? nullptr : &m_local_targets[port]);
        }
        for (Priority priority : k_priorities) {
            for (ExecutionTarget & target : m_shared_targets) { m_execution_inputs.emplace_back(&target.getQueue(priority)); }
        }
        for (std::size_t i = 0; i <= shared; ++i) {
            m_executors.emplace_back(std::span {m_execution_inputs}, shared, i % shared, coordinator);
        }
        for (ExecutionTarget & target : m_local_targets) {
            const std::size_t first = m_execution_inputs.size();
            for (Priority priority : k_priorities) { m_execution_inputs.emplace_back(&target.getQueue(priority)); }
            m_executors.emplace_back(std::span {m_execution_inputs}.subspan(first, k_priority_count), 1, 0, coordinator);
        }
        for (std::size_t dispatcher = 0; dispatcher < counts.m_dispatchers; ++dispatcher) {
            const std::size_t first = m_request_inputs.size();
            std::size_t count = 0;
            for (Priority priority : k_priorities) {
                count = 1;
                m_request_inputs.emplace_back(&m_submissions[0].getQueue(priority));
                for (std::size_t port = dispatcher; port < ports; port += counts.m_dispatchers) {
                    m_request_inputs.emplace_back(&m_submissions[port + 1].getQueue(priority));
                    ++count;
                }
            }
            m_dispatchers.emplace_back(std::span {m_request_inputs}.subspan(first, count * k_priority_count), count,
                std::span {m_scheduler_targets}, std::span {m_shared_targets});
        }
    }

    admission_t & getSubmissionSink(std::size_t index) noexcept { return m_submissions[index].getAdmission(); }
    std::span<dispatcher_t> getDispatchers() noexcept { return m_dispatchers; }
    execution_t & getSharedExecutor(std::size_t index) noexcept { return m_executors[index]; }
    execution_t & getLocalExecutor(std::size_t port) noexcept
    { return m_executors[m_executors.size() - m_local_targets.size() + port]; }

    void cancelRemaining(Coordinator & coordinator) noexcept
    {
        for (DispatchComponent & dispatcher : m_dispatchers) { dispatcher.cancel(coordinator); }
        CompletionTracker<Cancel, Coordinator> sink {Cancel {}, coordinator};
        const auto cancel_target = [&sink](ExecutionTarget & target) {
            for (Priority priority : k_priorities) {
                std::ranges::for_each(queue::utils::drain(target.getQueue(priority)),
                    [&sink](Record & record) noexcept { sink.receive(record); });
            }
        };
        for (ExecutionTarget & target : m_shared_targets) { cancel_target(target); }
        for (ExecutionTarget & target : m_local_targets) { cancel_target(target); }
    }
private:
    FixedCapacityList<SubmissionEndpoint> m_submissions;
    FixedCapacityList<ExecutionTarget> m_local_targets;
    FixedCapacityList<ExecutionTarget> m_shared_targets;
    FixedCapacityList<SubmissionQueue *> m_request_inputs;
    FixedCapacityList<ExecutionQueue *> m_execution_inputs;
    FixedCapacityList<ExecutionTarget *> m_scheduler_targets;
    FixedCapacityList<DispatchComponent> m_dispatchers;
    FixedCapacityList<ExecutionComponent> m_executors;
};

} // namespace lcf::async::details
