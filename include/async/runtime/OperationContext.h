#pragma once

#include <async/config/macros.h>
#include <async/core/driver/dispatcher/BasicDispatcher.h>
#include <async/core/driver/executor/BasicExecutor.h>
#include <async/core/executable/AnyExecutableRef.h>
#include <async/core/notify/SignalNotifier.h>
#include <async/core/sink/CancelExecutableSink.h>
#include <async/core/sink/ExecuteExecutableSink.h>
#include <async/queue/intrusive/mpmc/Queue.h>
#include <async/runtime/ExecutionPort.h>
#include <async/runtime/SpawnHandle.h>
#include <async/runtime/SubmissionPort.h>
#include <async/runtime/SubmissionSink.h>
#include <async/runtime/WakeHandle.h>
#include <async/runtime/declarations/concepts.h>
#include <async/runtime/declarations/create_info.h>
#include <async/runtime/details/ManagedOperationRuntime.h>
#include <async/runtime/details/OperationScheduling.h>
#include <async/runtime/details/error_handling.h>
#include <async/runtime/scheduling/SchedulingRecord.h>

#include <atomic>
#include <cassert>
#include <optional>
#include <thread>

LCF_ASYNC_EXPORT
namespace lcf::async {

struct DefaultOperationContextComponents
{
    using thread_handle_t = std::thread;
    using executable_t = AnyExecutableRef;
    using record_t = SchedulingRecord<executable_t>;
    using submission_queue_t = queue::intrusive::mpmc::Queue<record_t>;
    using execution_queue_t = queue::intrusive::mpmc::Queue<record_t>;
    template <typename Queue, typename Notifier>
    using submission_sink_t = SubmissionSink<Queue, Notifier>;
    template <typename Record>
    using execute_sink_t = ExecuteExecutableSink<Record>;
    template <typename Record>
    using cancel_sink_t = CancelExecutableSink<Record>;
    template <typename Stream, typename Sink>
    using dispatcher_t = BasicDispatcher<Stream, Sink>;
    template <typename Stream, typename Sink>
    using executor_t = BasicExecutor<Stream, Sink>;
};

template <typename Components = DefaultOperationContextComponents>
requires operation_context_components_c<Components>
class BasicOperationContext
{
    template <typename, bool> friend class ExecutionPort;
    using ThreadHandle = typename Components::thread_handle_t;
    using Signal = details::ContextSignal;
    using Notifier = notify::SignalNotifier<Signal>;
    using Coordinator = details::ContextCoordinator<Signal>;
    using Scheduling = details::OperationScheduling<Components, Coordinator, Notifier>;
    using SharedSubmissionPort = SubmissionPort<typename Scheduling::submission_endpoint_t, false>;
    using LocalSubmissionPort = SubmissionPort<typename Scheduling::submission_endpoint_t, true>;
    using SharedExecutionPort = ExecutionPort<BasicOperationContext, true>;
    using LocalExecutionPort = ExecutionPort<BasicOperationContext, false>;
public:
    static ContextStorageRequirements get_storage_requirements(const OperationContextInfo & info) noexcept
    {
        const auto [runtime_size, runtime_alignment] = Scheduling::get_storage_requirements(info);
        const auto [worker_size, worker_alignment] = Scheduling::get_worker_storage_requirements(info);
        return {runtime_size, runtime_alignment, worker_size, worker_alignment};
    }
public:
    ~BasicOperationContext() noexcept
    {
        if (m_operation_scheduling and not this->isClosed()) {
            this->requestStop();
            (void)this->drain();
        }
    }
    explicit BasicOperationContext(WakeHandle wake_handle = {}) noexcept : m_context_signal(wake_handle) {}
    BasicOperationContext(const BasicOperationContext &) = delete;
    BasicOperationContext(BasicOperationContext &&) = delete;
    BasicOperationContext & operator=(const BasicOperationContext &) = delete;
    BasicOperationContext & operator=(BasicOperationContext &&) = delete;
public:
    std::error_code create(OperationContextInfo info) noexcept
    {
        if (m_operation_scheduling) { return std::make_error_code(std::errc::operation_in_progress); }
        if (not info.isValid()) { return std::make_error_code(std::errc::invalid_argument); }
        const auto ec = details::try_to_expected([&] {
            m_operation_scheduling.emplace(info, m_context_coordinator, Notifier {m_context_signal});
        }).error_or(std::error_code {});
        if (ec) { return ec; }
        m_domain_id = info.getDomainId();
        m_managed_operation_runtime.configure(info.getOperationMemoryResource());
        return {};
    }
    template <thread_launcher_c<ThreadHandle> Launcher = ThreadLauncher<ThreadHandle>>
    std::error_code start(Launcher launcher = {}) noexcept
    {
        if (not m_operation_scheduling or m_context_coordinator.isStopRequested()) {
            return std::make_error_code(std::errc::operation_not_permitted);
        }
        if (not m_workers_started and m_operation_scheduling->hasWorkers()) {
            const auto ec = m_operation_scheduling->startWorkers(launcher);
            m_workers_started = not ec;
            m_context_coordinator.reportErrorCode(ec);
        }
        return m_context_coordinator.getErrorCode();
    }
    SharedSubmissionPort getSubmissionPort() noexcept
    {
        assert(m_operation_scheduling.has_value());
        auto & endpoint = m_operation_scheduling->getSharedSubmissionEndpoint();
        return SharedSubmissionPort {endpoint, m_domain_id, endpoint.getPriority()};
    }
    LocalSubmissionPort getSubmissionPort(PortToken port_token) noexcept
    {
        assert(m_operation_scheduling.has_value() and port_token.getDomainId() == m_domain_id);
        auto & endpoint = m_operation_scheduling->getLocalSubmissionEndpoint(port_token.getIndex());
        return LocalSubmissionPort {endpoint, port_token, endpoint.getPriority()};
    }
    SharedExecutionPort getExecutionPort() noexcept { return SharedExecutionPort {*this}; }
    LocalExecutionPort getExecutionPort(PortToken port_token) noexcept
    {
        assert(m_operation_scheduling.has_value() and port_token.getDomainId() == m_domain_id);
        return LocalExecutionPort {*this, port_token.getIndex()};
    }
    SpawnHandle getSpawnHandle() noexcept { return SpawnHandle {m_managed_operation_runtime}; }
    ExecutionReport driveOne() noexcept { return this->stepOwner(false); }
    bool isClosed() const noexcept { return m_closed.load(std::memory_order_acquire); }
    bool isEmpty() const noexcept { return m_context_coordinator.isEmpty() and m_managed_operation_runtime.isEmpty(); }
    bool isStopRequested() const noexcept { return m_context_coordinator.isStopRequested(); }
    std::error_code getErrorCode() const noexcept { return m_context_coordinator.getErrorCode(); }
    void closeManagedStarts() noexcept { m_managed_operation_runtime.close(); }
    void requestStop() noexcept { m_context_coordinator.requestStop(); this->closeManagedStarts(); }
    std::error_code drain() noexcept
    {
        if (not m_operation_scheduling or this->isClosed()) { return this->getErrorCode(); }
        this->closeManagedStarts();
        while (not this->isClosed()) {
            const auto observed = m_context_signal.observe();
            const auto report = this->driveOne();
            if (not report.isSucceeded() and not this->isClosed()) { m_context_signal.wait(observed); }
        }
        return this->getErrorCode();
    }
private:
    void stopRuntime() noexcept
    {
        if (m_runtime_stopped) { return; }
        this->requestStop();
        m_context_coordinator.closeSubmissions();
        m_operation_scheduling->joinWorkers();
        m_context_coordinator.waitForExecutions();
        m_operation_scheduling->cancelRemaining();
        m_runtime_stopped = true;
    }
    ExecutionReport stepOwner(bool execute_shared) noexcept
    {
        if (not m_operation_scheduling or this->isClosed()) { return ExecutionReport::make_from_stopped(); }
        if (m_managed_operation_runtime.isClosedAndEmpty()) { m_context_coordinator.closeSubmissions(); }
        // Assist with shared work only when requested via ExecutionPort or when no workers are running.
        const bool execute_work = not m_context_coordinator.isStopRequested() and (execute_shared or not m_workers_started);
        const auto report = execute_work ? m_operation_scheduling->executeOne() : ExecutionReport {};
        m_context_coordinator.reportErrorCode(report.getErrorCode());
        if (m_context_coordinator.isStopRequested() or m_context_coordinator.isFinished()) { this->stopRuntime(); }
        if (m_runtime_stopped and this->isEmpty()) {
            m_closed.store(true, std::memory_order_release);
            m_context_signal.notifyAll();
            if (const auto ec = this->getErrorCode()) {
                return ExecutionReport::make_from_error_code(ec, report.getExecutedCount());
            }
            return ExecutionReport::make_from_stopped(report.getExecutedCount());
        }
        return report;
    }
    ExecutionReport executeOne(std::size_t port) noexcept
    {
        const details::ExecutionGuard guard {m_context_coordinator};
        if (not guard) { return ExecutionReport::make_from_stopped(); }
        const auto report = m_operation_scheduling->executeOne(port);
        m_context_coordinator.reportErrorCode(report.getErrorCode());
        return report;
    }
private:
    Signal m_context_signal;
    Coordinator m_context_coordinator {m_context_signal};
    details::ManagedOperationRuntime m_managed_operation_runtime {m_context_signal};
    std::optional<Scheduling> m_operation_scheduling;
    std::uint32_t m_domain_id = 0;
    std::atomic<bool> m_closed {false};
    bool m_workers_started = false;
    bool m_runtime_stopped = false;
};

using OperationContext = BasicOperationContext<>;

template <typename ContextType = OperationContext>
ContextStorageRequirements OperationContextInfo::getStorageRequirements() const noexcept
{ return ContextType::get_storage_requirements(*this); }

} // namespace lcf::async
