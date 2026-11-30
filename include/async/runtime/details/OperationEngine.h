#pragma once

#include <async/core/driver/declarations/structs.h>
#include <async/core/executable/AnyExecutableRef.h>
#include <async/core/notify/declarations/concepts.h>
#include <async/core/policy/RoundRobin.h>
#include <async/core/policy/WeightedPriority.h>
#include <async/core/policy/utils/selected.h>
#include <async/core/worker/BasicWorker.h>
#include <async/queue/utils/drain.h>
#include <async/runtime/declarations/concepts.h>
#include <async/runtime/declarations/create_info.h>
#include <async/runtime/declarations/structs.h>
#include <async/runtime/details/containers/FixedCapacityList.h>
#include <async/runtime/details/sink/PriorityQueueSink.h>
#include <async/runtime/details/stream/DispatchRequestStream.h>
#include <async/runtime/details/stream/PriorityStream.h>
#include <async/runtime/details/stream/WorkStealingStream.h>
#include <async/runtime/scheduling/SchedulingRecord.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <algorithm>
#include <array>
#include <memory>
#include <mutex>
#include <span>
#include <system_error>
#include <utility>

namespace lcf::async::details {

template <
    join_handle_c ThreadHandle,
    template <typename> typename SubmissionQueue,
    template <typename> typename ExecutionQueue,
    worker_coordinator_c Coordinator,
    notify::notifier_c Notifier>
requires activity_coordinator_c<Coordinator>
    and requires(Coordinator & coordinator) { { coordinator.requestStop() } noexcept -> std::same_as<void>; }
class OperationEngine
{
    using Record = SchedulingRecord<AnyExecutableRef>;
    using RequestQueue = SubmissionQueue<Record>;
    using WorkQueue = ExecutionQueue<Record>;
    using ExecutionTarget = PriorityQueueSink<WorkQueue, Notifier>;
    using RequestBand = DispatchRequestStream<RequestQueue, policy::RoundRobin>;
    using RequestStream = PriorityStream<RequestBand, policy::WeightedPriority<4, 2, 1>>;
    using ExecutionBand = WorkStealingStream<WorkQueue, policy::RoundRobin>;
    using ExecutionStream = PriorityStream<ExecutionBand, policy::WeightedPriority<4, 2, 1>>;
    template <typename Queue>
    using PriorityBands = std::array<std::span<Queue *>, k_priority_count>;

    struct StorageCounts
    {
        std::size_t m_ports;
        std::size_t m_workers;
        std::size_t m_dispatchers;
        std::size_t m_scheduler_targets;

        std::size_t getSharedTargetCount() const noexcept { return std::max<std::size_t>(m_workers, 1); }
        std::size_t getRequestInputCount() const noexcept { return (m_ports + m_dispatchers) * k_priority_count; }
        std::size_t getSharedInputCount() const noexcept { return this->getSharedTargetCount() * k_priority_count; }
        std::size_t getExecutorCount() const noexcept { return 1 + m_workers + m_ports; }
    };
    static StorageCounts get_storage_counts(const RuntimeContextInfo & info) noexcept
    { return {info.getPortPriorities().size(), info.getWorkerCount(), info.getDispatcherCount(), info.getTargets().size()}; }

    class ExecutionComponent
    {
    public:
        ~ExecutionComponent() noexcept = default;
        ExecutionComponent() = delete;
        ExecutionComponent(const PriorityBands<WorkQueue> & bands, std::size_t local_index, Coordinator & coordinator) :
            m_stream([&](Priority priority) {
                const auto band = bands[priority_index(priority)];
                const auto peers = band.size() > 1 ? band : std::span<WorkQueue *> {};
                return ExecutionBand {*band[local_index], peers};
            }),
            m_coordinator_p(std::addressof(coordinator)) {}
        ExecutionComponent(ExecutionTarget & target, Coordinator & coordinator) :
            m_stream([&](Priority priority) { return ExecutionBand {target.getQueue(priority)}; }),
            m_coordinator_p(std::addressof(coordinator)) {}
        ExecutionComponent(const ExecutionComponent &) = delete;
        ExecutionComponent(ExecutionComponent &&) = delete;
        ExecutionComponent & operator=(const ExecutionComponent &) = delete;
        ExecutionComponent & operator=(ExecutionComponent &&) = delete;
    public:
        StepReport executeOne() noexcept
        {
            Record * const record_p = m_stream.pullOne();
            if (not record_p) { return {}; }
            record_p->getExecutable().execute();
            m_coordinator_p->complete();
            return StepReport::make_from_succeeded();
        }
        bool isEmpty() const noexcept { return m_stream.isEmpty(); }
    private:
        ExecutionStream m_stream;
        Coordinator * m_coordinator_p;
    };

    class DispatchComponent
    {
    public:
        ~DispatchComponent() noexcept = default;
        DispatchComponent() = delete;
        DispatchComponent(const PriorityBands<RequestQueue> & bands, std::span<ExecutionTarget *> targets,
            std::span<ExecutionTarget> shared_targets) :
            m_stream([&](Priority priority) { return RequestBand {bands[priority_index(priority)]}; }),
            m_targets(targets), m_shared_targets(shared_targets) {}
        DispatchComponent(const DispatchComponent &) = delete;
        DispatchComponent(DispatchComponent &&) = delete;
        DispatchComponent & operator=(const DispatchComponent &) = delete;
        DispatchComponent & operator=(DispatchComponent &&) = delete;
    public:
        StepReport dispatchOne() noexcept
        {
            // Wait for an in-flight dispatch so workers cannot mistake contention for no work.
            const std::lock_guard lock {m_mutex};
            Record * const record_p = m_stream.pullOne();
            if (not record_p) { return {}; }
            const auto ec = this->route(*record_p);
            if (not ec) { return StepReport::make_from_succeeded(); }
            m_stream.requeue(*record_p);
            if (ec == std::errc::no_buffer_space) { return {}; }
            return StepReport::make_from_error_code(ec);
        }
        bool isEmpty() const noexcept
        {
            const std::lock_guard lock {m_mutex};
            return m_stream.isEmpty();
        }
        template <typename Cancel>
        void cancelRemaining(Cancel && cancel) noexcept
        {
            while (Record * const record_p = m_stream.pullAny()) { cancel(*record_p); }
        }
    private:
        std::error_code route(Record & record) noexcept
        {
            const std::size_t index = record.getSchedulerIndex();
            if (index >= m_targets.size()) { return std::make_error_code(std::errc::invalid_argument); }
            if (ExecutionTarget * const target_p = m_targets[index]) { return target_p->receive(record); }
            for (ExecutionTarget & target : m_shared_targets | utils::selected(m_shared_policy)) {
                const auto ec = target.receive(record);
                if (ec != std::errc::no_buffer_space) { return ec; }
            }
            return std::make_error_code(std::errc::no_buffer_space);
        }
    private:
        RequestStream m_stream;
        std::span<ExecutionTarget *> m_targets;
        std::span<ExecutionTarget> m_shared_targets;
        policy::RoundRobin m_shared_policy {};
        mutable std::mutex m_mutex;
    };

    class SharedExecutor
    {
    public:
        ~SharedExecutor() noexcept = default;
        SharedExecutor() = delete;
        SharedExecutor(std::span<DispatchComponent> dispatchers, ExecutionComponent & executor) noexcept :
            m_dispatchers(dispatchers), m_executor_p(std::addressof(executor)) {}
        SharedExecutor(const SharedExecutor &) = delete;
        SharedExecutor(SharedExecutor &&) noexcept = default;
        SharedExecutor & operator=(const SharedExecutor &) = delete;
        SharedExecutor & operator=(SharedExecutor &&) = delete;
    public:
        StepReport executeOne() noexcept
        {
            const StepReport dispatch_report = this->dispatchOne();
            if (dispatch_report.isFailed()) { return dispatch_report; }
            if (const StepReport report = m_executor_p->executeOne(); not report.isIdle()) { return report; }
            if (dispatch_report.isSucceeded()) { return StepReport::make_from_succeeded(0); }
            return {};
        }
    private:
        StepReport dispatchOne() noexcept
        {
            for (DispatchComponent & dispatcher : m_dispatchers | utils::selected(m_selection)) {
                if (const StepReport report = dispatcher.dispatchOne(); not report.isIdle()) { return report; }
            }
            return {};
        }
    private:
        std::span<DispatchComponent> m_dispatchers;
        policy::RoundRobin m_selection {};
        ExecutionComponent * m_executor_p;
    };

    using Worker = BasicWorker<SharedExecutor, Coordinator, ThreadHandle>;
public:
    using submission_sink_t = SubmissionSink<RequestQueue, Notifier, Coordinator>;
public:
    static StorageRequirements get_storage_requirements(const RuntimeContextInfo & info) noexcept
    {
        const auto counts = get_storage_counts(info);
        return StorageRequirements::for_type<submission_sink_t>(counts.m_ports + 1)
            + StorageRequirements::for_type<ExecutionTarget>(counts.m_ports)
            + StorageRequirements::for_type<ExecutionTarget>(counts.getSharedTargetCount())
            + StorageRequirements::for_type<RequestQueue *>(counts.getRequestInputCount())
            + StorageRequirements::for_type<WorkQueue *>(counts.getSharedInputCount())
            + StorageRequirements::for_type<ExecutionTarget *>(counts.m_scheduler_targets)
            + StorageRequirements::for_type<DispatchComponent>(counts.m_dispatchers)
            + StorageRequirements::for_type<ExecutionComponent>(counts.getExecutorCount());
    }
    static StorageRequirements get_worker_storage_requirements(const RuntimeContextInfo & info) noexcept
    { return StorageRequirements::for_type<Worker>(info.getWorkerCount()); }
public:
    ~OperationEngine() noexcept = default;
    OperationEngine() = delete;
    OperationEngine(const RuntimeContextInfo & info, Coordinator & coordinator, Notifier notifier) :
        OperationEngine(info, coordinator, notifier, get_storage_counts(info), info.getRuntimeMemoryResource()) {}
    OperationEngine(const OperationEngine &) = delete;
    OperationEngine(OperationEngine &&) = delete;
    OperationEngine & operator=(const OperationEngine &) = delete;
    OperationEngine & operator=(OperationEngine &&) = delete;
public:
    submission_sink_t & getSharedSubmissionSink() noexcept { return m_submissions.front(); }
    submission_sink_t & getLocalSubmissionSink(std::size_t port) noexcept { return m_submissions[port + 1]; }
    StepReport executeOne() noexcept { return m_owner_executor.executeOne(); }
    StepReport executeOne(std::size_t port) noexcept
    { return std::span {m_executors}.last(m_local_targets.size())[port].executeOne(); }
    bool isSharedIdle() const noexcept
    { return m_executors.front().isEmpty() and std::ranges::all_of(m_dispatchers, &DispatchComponent::isEmpty); }
    bool isPortIdle(std::size_t port) const noexcept
    { return std::span {m_executors}.last(m_local_targets.size())[port].isEmpty(); }
    bool hasWorkers() const noexcept { return not m_workers.empty(); }
    template <thread_launcher_c<ThreadHandle> Launcher>
    std::error_code startWorkers(Launcher & launcher) noexcept
    {
        for (Worker & worker : m_workers) {
            if (const auto ec = worker.start(launcher)) {
                m_coordinator_p->requestStop();
                this->joinWorkers();
                return ec;
            }
        }
        return {};
    }
    void joinWorkers() noexcept { for (Worker & worker : m_workers) { worker.join(); } }
    void cancelRemaining() noexcept
    {
        const auto cancel = [this](Record & record) noexcept {
            record.getExecutable().cancel();
            m_coordinator_p->complete();
        };
        const auto drain_targets = [&](auto & targets) noexcept {
            for (ExecutionTarget & target : targets) {
                for (const Priority priority : k_priorities) {
                    for (Record & record : queue::utils::drain(target.getQueue(priority))) { cancel(record); }
                }
            }
        };
        for (DispatchComponent & dispatcher : m_dispatchers) { dispatcher.cancelRemaining(cancel); }
        drain_targets(m_shared_targets);
        drain_targets(m_local_targets);
    }
private:
    OperationEngine(const RuntimeContextInfo & info, Coordinator & coordinator, Notifier notifier,
        StorageCounts counts, std::pmr::memory_resource & resource) :
        m_coordinator_p(std::addressof(coordinator)),
        m_submissions(counts.m_ports + 1, resource), m_local_targets(counts.m_ports, resource),
        m_shared_targets(counts.getSharedTargetCount(), resource), m_request_inputs(counts.getRequestInputCount(), resource),
        m_shared_inputs(counts.getSharedInputCount(), resource), m_scheduler_targets(counts.m_scheduler_targets, resource),
        m_dispatchers(counts.m_dispatchers, resource), m_executors(counts.getExecutorCount(), resource),
        m_owner_executor(this->assemble(info, coordinator, notifier)),
        m_workers(counts.m_workers, info.getWorkerMemoryResource())
    {
        for (std::size_t worker = 0; worker < counts.m_workers; ++worker) {
            m_workers.emplace_back(SharedExecutor {m_dispatchers, m_executors[worker + 1]}, coordinator);
        }
    }
    SharedExecutor assemble(const RuntimeContextInfo & info, Coordinator & coordinator, Notifier notifier)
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
    PriorityBands<WorkQueue> buildSharedBands()
    {
        PriorityBands<WorkQueue> bands {};
        for (const Priority priority : k_priorities) {
            const std::size_t first = m_shared_inputs.size();
            for (ExecutionTarget & target : m_shared_targets) { m_shared_inputs.emplace_back(&target.getQueue(priority)); }
            bands[priority_index(priority)] = std::span {m_shared_inputs}.subspan(first);
        }
        return bands;
    }
    void createExecutors(std::size_t worker_count, Coordinator & coordinator)
    {
        const auto shared_bands = this->buildSharedBands();
        // Executor 0 serves the owner; executors [1, worker_count] serve workers; the tail serves local ports.
        m_executors.emplace_back(shared_bands, 0, coordinator);
        for (std::size_t worker = 0; worker < worker_count; ++worker) {
            m_executors.emplace_back(shared_bands, (worker + 1) % m_shared_targets.size(), coordinator);
        }
        for (ExecutionTarget & target : m_local_targets) { m_executors.emplace_back(target, coordinator); }
    }
    void createDispatchers(std::size_t dispatcher_count)
    {
        for (std::size_t dispatcher = 0; dispatcher < dispatcher_count; ++dispatcher) {
            PriorityBands<RequestQueue> bands {};
            for (const Priority priority : k_priorities) {
                const std::size_t first = m_request_inputs.size();
                m_request_inputs.emplace_back(&m_submissions.front().getQueue(priority));
                for (std::size_t port = dispatcher + 1; port < m_submissions.size(); port += dispatcher_count) {
                    m_request_inputs.emplace_back(&m_submissions[port].getQueue(priority));
                }
                bands[priority_index(priority)] = std::span {m_request_inputs}.subspan(first);
            }
            m_dispatchers.emplace_back(bands, m_scheduler_targets, m_shared_targets);
        }
    }
private:
    Coordinator * m_coordinator_p;
    FixedCapacityList<submission_sink_t> m_submissions;
    FixedCapacityList<ExecutionTarget> m_local_targets;
    FixedCapacityList<ExecutionTarget> m_shared_targets;
    FixedCapacityList<RequestQueue *> m_request_inputs;
    FixedCapacityList<WorkQueue *> m_shared_inputs;
    FixedCapacityList<ExecutionTarget *> m_scheduler_targets;
    FixedCapacityList<DispatchComponent> m_dispatchers;
    FixedCapacityList<ExecutionComponent> m_executors;
    SharedExecutor m_owner_executor;
    FixedCapacityList<Worker> m_workers;
};

} // namespace lcf::async::details
