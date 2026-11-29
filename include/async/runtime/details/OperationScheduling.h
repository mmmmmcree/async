#pragma once

#include <async/core/stream/utils/pull_all.h>
#include <async/queue/utils/drain.h>
#include <async/runtime/declarations/concepts.h>
#include <async/runtime/declarations/create_info.h>
#include <async/runtime/declarations/structs.h>
#include <async/runtime/details/DispatchingExecutor.h>
#include <async/runtime/details/WorkerPool.h>
#include <async/runtime/details/containers/FixedCapacityList.h>
#include <async/runtime/details/sink/SubmissionEndpointSink.h>
#include <async/runtime/details/sink/TrackedCompletionSink.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <algorithm>
#include <cassert>
#include <mutex>
#include <span>
#include <utility>

namespace lcf::async::details {

template <typename Components, typename Coordinator, notify::notifier_c Notifier>
class OperationScheduling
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
    using Completion = TrackedCompletionSink<Execute, Coordinator>;
    using Cancellation = TrackedCompletionSink<Cancel, Coordinator>;
    using Executor = typename Components::template executor_t<ExecutionStream, Completion>;
    using Dispatcher = typename Components::template dispatcher_t<RequestStream, DispatchSink>;

    struct StorageCounts
    {
        std::size_t m_ports;
        std::size_t m_workers;
        std::size_t m_dispatchers;
        std::size_t m_scheduler_targets;

        std::size_t getSharedTargetCount() const noexcept { return std::max<std::size_t>(m_workers, 1); }
        std::size_t getRequestInputCount() const noexcept { return (m_ports + m_dispatchers) * k_priority_count; }
        std::size_t getExecutionInputCount() const noexcept { return (m_ports + this->getSharedTargetCount()) * k_priority_count; }
        std::size_t getExecutorCount() const noexcept { return 1 + m_workers + m_ports; }
    };
    static StorageCounts get_storage_counts(const OperationContextInfo & info) noexcept
    { return {info.getPortPriorities().size(), info.getWorkerCount(), info.getDispatcherCount(), info.getTargets().size()}; }

    // Every priority has one queue per input endpoint, in the same endpoint order.
    template <typename Queue>
    static std::span<Queue *> inputs_for_priority(std::span<Queue *> inputs, Priority priority) noexcept
    {
        assert(inputs.size() % k_priority_count == 0);
        const std::size_t band_size = inputs.size() / k_priority_count;
        return inputs.subspan(priority_index(priority) * band_size, band_size);
    }

    class ExecutionComponent
    {
    public:
        ~ExecutionComponent() noexcept = default;
        ExecutionComponent() = delete;
        ExecutionComponent(std::span<ExecutionQueue *> queues, std::size_t local_index, Coordinator & coordinator) :
            m_stream([=](Priority priority) { return ExecutionBand {inputs_for_priority(queues, priority), local_index}; }),
            m_executor(m_stream, Completion {Execute {}, coordinator}) {}
        ExecutionComponent(const ExecutionComponent &) = delete;
        ExecutionComponent(ExecutionComponent &&) = delete;
        ExecutionComponent & operator=(const ExecutionComponent &) = delete;
        ExecutionComponent & operator=(ExecutionComponent &&) = delete;
    public:
        ExecutionReport executeOne() noexcept { return m_executor.executeOne(); }
    private:
        ExecutionStream m_stream;
        Executor m_executor;
    };

    class DispatchComponent
    {
    public:
        ~DispatchComponent() noexcept = default;
        DispatchComponent() = delete;
        DispatchComponent(std::span<SubmissionQueue *> inputs, std::span<ExecutionTarget *> targets,
            std::span<ExecutionTarget> shared_targets) :
            m_stream([=](Priority priority) { return RequestBand {inputs_for_priority(inputs, priority)}; }),
            m_dispatcher(m_stream, DispatchSink {targets, shared_targets}) {}
        DispatchComponent(const DispatchComponent &) = delete;
        DispatchComponent(DispatchComponent &&) = delete;
        DispatchComponent & operator=(const DispatchComponent &) = delete;
        DispatchComponent & operator=(DispatchComponent &&) = delete;
    public:
        DispatchReport dispatchOne() noexcept
        {
            // A contended dispatcher can still have queued requests. Wait for its
            // current step so a worker cannot mistake contention for no work.
            const std::lock_guard lock {m_mutex};
            return m_dispatcher.dispatchOne();
        }
        void cancelRemaining(Cancellation & sink) noexcept
        { for (Record & record : utils::pull_all(m_stream)) { sink.receive(record); } }
    private:
        RequestStream m_stream;
        Dispatcher m_dispatcher;
        std::mutex m_mutex;
    };

    using SharedExecutor = DispatchingExecutor<DispatchComponent, ExecutionComponent, policy::RoundRobin>;
    using Pool = WorkerPool<SharedExecutor, Coordinator, typename Components::thread_handle_t>;
public:
    using submission_endpoint_t = SubmissionEndpointSink<Submission, Coordinator>;
public:
    static StorageRequirements get_storage_requirements(const OperationContextInfo & info) noexcept
    {
        const auto counts = get_storage_counts(info);
        return StorageRequirements::for_type<submission_endpoint_t>(counts.m_ports + 1)
            + StorageRequirements::for_type<ExecutionTarget>(counts.m_ports)
            + StorageRequirements::for_type<ExecutionTarget>(counts.getSharedTargetCount())
            + StorageRequirements::for_type<SubmissionQueue *>(counts.getRequestInputCount())
            + StorageRequirements::for_type<ExecutionQueue *>(counts.getExecutionInputCount())
            + StorageRequirements::for_type<ExecutionTarget *>(counts.m_scheduler_targets)
            + StorageRequirements::for_type<DispatchComponent>(counts.m_dispatchers)
            + StorageRequirements::for_type<ExecutionComponent>(counts.getExecutorCount());
    }
    static StorageRequirements get_worker_storage_requirements(const OperationContextInfo & info) noexcept
    { return Pool::get_storage_requirements(info.getWorkerCount()); }
public:
    ~OperationScheduling() noexcept = default;
    OperationScheduling() = delete;
    OperationScheduling(const OperationContextInfo & info, Coordinator & coordinator, Notifier notifier) :
        OperationScheduling(info, coordinator, notifier, get_storage_counts(info), info.getRuntimeMemoryResource()) {}
    OperationScheduling(const OperationScheduling &) = delete;
    OperationScheduling(OperationScheduling &&) = delete;
    OperationScheduling & operator=(const OperationScheduling &) = delete;
    OperationScheduling & operator=(OperationScheduling &&) = delete;
public:
    submission_endpoint_t & getSharedSubmissionEndpoint() noexcept { return m_submissions.front(); }
    submission_endpoint_t & getLocalSubmissionEndpoint(std::size_t port) noexcept
    { assert(port + 1 < m_submissions.size()); return m_submissions[port + 1]; }
    ExecutionReport executeOne() noexcept { return m_owner_executor.executeOne(); }
    ExecutionReport executeOne(std::size_t port) noexcept
    { assert(port < m_local_targets.size()); return std::span {m_executors}.last(m_local_targets.size())[port].executeOne(); }
    bool hasWorkers() const noexcept { return not m_workers.isEmpty(); }
    template <thread_launcher_c<typename Components::thread_handle_t> Launcher>
    std::error_code startWorkers(Launcher & launcher) noexcept { return m_workers.start(launcher); }
    void joinWorkers() noexcept { m_workers.join(); }
    void cancelRemaining() noexcept
    {
        for (DispatchComponent & dispatcher : m_dispatchers) { dispatcher.cancelRemaining(m_cancellation); }
        for (ExecutionQueue * queue_p : m_execution_inputs) {
            for (Record & record : queue::utils::drain(*queue_p)) { m_cancellation.receive(record); }
        }
    }
private:
    OperationScheduling(const OperationContextInfo & info, Coordinator & coordinator, Notifier notifier,
        StorageCounts counts, std::pmr::memory_resource & resource) :
        m_cancellation(Cancel {}, coordinator),
        m_submissions(counts.m_ports + 1, {&resource}), m_local_targets(counts.m_ports, {&resource}),
        m_shared_targets(counts.getSharedTargetCount(), {&resource}), m_request_inputs(counts.getRequestInputCount(), {&resource}),
        m_execution_inputs(counts.getExecutionInputCount(), {&resource}), m_scheduler_targets(counts.m_scheduler_targets, {&resource}),
        m_dispatchers(counts.m_dispatchers, {&resource}), m_executors(counts.getExecutorCount(), {&resource}),
        m_owner_executor(this->assemble(info, coordinator, notifier)),
        m_workers(counts.m_workers, coordinator, info.getWorkerMemoryResource(), [this](std::size_t index) {
            return SharedExecutor {m_dispatchers, m_executors[index + 1]};
        }) {}
    SharedExecutor assemble(const OperationContextInfo & info, Coordinator & coordinator, Notifier notifier)
    {
        m_submissions.emplace_back(info.getSharedPortPriority(), notifier, coordinator);
        for (const Priority priority : info.getPortPriorities()) {
            m_submissions.emplace_back(priority, notifier, coordinator);
            m_local_targets.emplace_back(notifier);
        }
        for (std::size_t i = 0; i < m_shared_targets.capacity(); ++i) { m_shared_targets.emplace_back(notifier); }
        for (const auto & [is_shared, port] : info.getTargets()) {
            m_scheduler_targets.emplace_back(is_shared ? nullptr : &m_local_targets[port]);
        }
        this->createExecutors(info.getWorkerCount(), coordinator);
        this->createDispatchers(info.getDispatcherCount());
        return SharedExecutor {m_dispatchers, m_executors.front()};
    }
    std::span<ExecutionQueue *> appendExecutionInputs(std::span<ExecutionTarget> targets)
    {
        const std::size_t first = m_execution_inputs.size();
        for (const Priority priority : k_priorities) {
            for (ExecutionTarget & target : targets) { m_execution_inputs.emplace_back(&target.getQueue(priority)); }
        }
        return std::span {m_execution_inputs}.subspan(first);
    }
    void createExecutors(std::size_t worker_count, Coordinator & coordinator)
    {
        const auto shared_inputs = this->appendExecutionInputs(m_shared_targets);
        // Executor 0 serves the owner; executors [1, worker_count] serve workers; the tail serves local ports.
        m_executors.emplace_back(shared_inputs, 0, coordinator);
        for (std::size_t worker = 0; worker < worker_count; ++worker) {
            m_executors.emplace_back(shared_inputs, (worker + 1) % m_shared_targets.size(), coordinator);
        }
        for (ExecutionTarget & target : m_local_targets) {
            m_executors.emplace_back(this->appendExecutionInputs({&target, 1}), 0, coordinator);
        }
    }
    void createDispatchers(std::size_t dispatcher_count)
    {
        for (std::size_t dispatcher = 0; dispatcher < dispatcher_count; ++dispatcher) {
            const std::size_t first = m_request_inputs.size();
            for (const Priority priority : k_priorities) {
                m_request_inputs.emplace_back(&m_submissions.front().getQueue(priority));
                for (std::size_t port = dispatcher + 1; port < m_submissions.size(); port += dispatcher_count) {
                    m_request_inputs.emplace_back(&m_submissions[port].getQueue(priority));
                }
            }
            m_dispatchers.emplace_back(std::span {m_request_inputs}.subspan(first), m_scheduler_targets, m_shared_targets);
        }
    }
private:
    Cancellation m_cancellation;
    FixedCapacityList<submission_endpoint_t> m_submissions;
    FixedCapacityList<ExecutionTarget> m_local_targets;
    FixedCapacityList<ExecutionTarget> m_shared_targets;
    FixedCapacityList<SubmissionQueue *> m_request_inputs;
    FixedCapacityList<ExecutionQueue *> m_execution_inputs;
    FixedCapacityList<ExecutionTarget *> m_scheduler_targets;
    FixedCapacityList<DispatchComponent> m_dispatchers;
    FixedCapacityList<ExecutionComponent> m_executors;
    SharedExecutor m_owner_executor;
    Pool m_workers;
};

} // namespace lcf::async::details
