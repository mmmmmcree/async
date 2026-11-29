#pragma once

#include <async/config/macros.h>
#include <async/core/notify/AnyWakeableRef.h>
#include <async/core/notify/SignalNotifier.h>
#include <async/queue/intrusive/mpmc/Queue.h>
#include <async/runtime/ExecutionPort.h>
#include <async/runtime/SubmissionPort.h>
#include <async/runtime/declarations/concepts.h>
#include <async/runtime/declarations/create_info.h>
#include <async/runtime/details/ContextSignal.h>
#include <async/runtime/details/OperationCoordinator.h>
#include <async/runtime/details/OperationScheduling.h>
#include <async/runtime/details/error_handling.h>
#include <async/runtime/handle/OperationSpawnHandle.h>
#include <async/runtime/operation/details/OperationScope.h>

#include <atomic>
#include <cassert>
#include <optional>
#include <thread>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <
    typename ThreadHandle = std::thread,
    template <typename> typename SubmissionQueue = queue::intrusive::mpmc::Queue,
    template <typename> typename ExecutionQueue = SubmissionQueue>
requires operation_context_components_c<ThreadHandle, SubmissionQueue, ExecutionQueue>
class BasicOperationContext
{
    template <typename, bool> friend class ExecutionPort;
    using Signal = details::ContextSignal;
    using Notifier = notify::SignalNotifier<Signal>;
    using Coordinator = details::OperationCoordinator<Signal>;
    using Scheduling = details::OperationScheduling<ThreadHandle, SubmissionQueue, ExecutionQueue, Coordinator, Notifier>;
    using SharedSubmissionPort = SubmissionPort<typename Scheduling::submission_sink_t, false>;
    using LocalSubmissionPort = SubmissionPort<typename Scheduling::submission_sink_t, true>;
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
        if (not this->isStopped()) {
            this->requestStop();
            (void)this->drain();
        }
    }
    BasicOperationContext() noexcept = default;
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
            m_operation_scheduling.emplace(info, m_operation_coordinator, Notifier {m_context_signal});
        }).error_or(std::error_code {});
        if (ec) { return ec; }
        m_domain_id = info.getDomainId();
        m_context_signal.setWakeTarget(info.getWakeTarget());
        m_operation_scope.configure(info.getOperationMemoryResource());
        return {};
    }
    template <thread_launcher_c<ThreadHandle> Launcher = ThreadLauncher<ThreadHandle>>
    std::error_code start(Launcher launcher = {}) noexcept
    {
        if (not m_operation_scheduling or m_operation_coordinator.isStopRequested()) {
            return std::make_error_code(std::errc::operation_not_permitted);
        }
        if (not m_workers_started and m_operation_scheduling->hasWorkers()) {
            const auto ec = m_operation_scheduling->startWorkers(launcher);
            m_workers_started = not ec;
            m_operation_coordinator.reportErrorCode(ec);
        }
        return m_operation_coordinator.getErrorCode();
    }
    SharedSubmissionPort getSubmissionPort() noexcept
    {
        assert(m_operation_scheduling.has_value());
        auto & sink = m_operation_scheduling->getSharedSubmissionSink();
        return SharedSubmissionPort {sink, m_domain_id, sink.getPriority()};
    }
    LocalSubmissionPort getSubmissionPort(PortToken port_token) noexcept
    {
        assert(m_operation_scheduling.has_value() and port_token.getDomainId() == m_domain_id);
        auto & sink = m_operation_scheduling->getLocalSubmissionSink(port_token.getIndex());
        return LocalSubmissionPort {sink, port_token, sink.getPriority()};
    }
    SharedExecutionPort getExecutionPort() noexcept { return SharedExecutionPort {*this}; }
    LocalExecutionPort getExecutionPort(PortToken port_token) noexcept
    {
        assert(m_operation_scheduling.has_value() and port_token.getDomainId() == m_domain_id);
        return LocalExecutionPort {*this, port_token.getIndex()};
    }
    OperationSpawnHandle getSpawnHandle() noexcept { return OperationSpawnHandle {m_operation_scope}; }
    StepReport driveOne() noexcept { return this->stepOwner(false); }
    bool isIdle() const noexcept { return m_operation_scope.isEmpty() and m_operation_coordinator.isEmpty(); }
    bool isStopped() const noexcept { return not m_operation_scheduling or m_stopped.load(std::memory_order_acquire); }
    bool isStopRequested() const noexcept { return m_operation_coordinator.isStopRequested(); }
    bool canWait() const noexcept { return this->canWaitOwner(false); }
    std::error_code getErrorCode() const noexcept { return m_operation_coordinator.getErrorCode(); }
    void closeManagedStarts() noexcept { m_operation_scope.close(); }
    void requestStop() noexcept { m_operation_coordinator.requestStop(); this->closeManagedStarts(); }
    std::error_code drain() noexcept
    {
        if (this->isStopped()) { return this->getErrorCode(); }
        this->closeManagedStarts();
        while (not this->isStopped()) {
            const auto observed = m_context_signal.observe();
            const auto report = this->driveOne();
            if (not report.isSucceeded() and not this->isStopped()) { m_context_signal.wait(observed); }
        }
        return this->getErrorCode();
    }
private:
    void stopRuntime() noexcept
    {
        if (m_runtime_stopped) { return; }
        this->requestStop();
        m_operation_coordinator.closeSubmissions();
        m_operation_scheduling->joinWorkers();
        m_operation_coordinator.waitForExecutions();
        m_operation_scheduling->cancelRemaining();
        m_runtime_stopped = true;
    }
    StepReport stepOwner(bool execute_shared) noexcept
    {
        if (this->isStopped()) { return StepReport::make_from_stopped(); }
        if (m_operation_scope.isClosedAndEmpty()) { m_operation_coordinator.closeSubmissions(); }
        // Assist with shared work only when requested via ExecutionPort or when no workers are running.
        const bool execute_work = not m_operation_coordinator.isStopRequested() and (execute_shared or not m_workers_started);
        const auto report = execute_work ? m_operation_scheduling->executeOne() : StepReport {};
        m_operation_coordinator.reportErrorCode(report.getErrorCode());
        if (m_operation_coordinator.isStopRequested() or m_operation_coordinator.isFinished()) { this->stopRuntime(); }
        if (m_runtime_stopped and this->isIdle()) {
            m_stopped.store(true, std::memory_order_release);
            m_context_signal.notifyAll();
            if (const auto ec = this->getErrorCode()) {
                return StepReport::make_from_error_code(ec, report.getCount());
            }
            return StepReport::make_from_stopped(report.getCount());
        }
        return report;
    }
    StepReport executeOne(std::size_t port) noexcept
    {
        const details::ExecutionGuard guard {m_operation_coordinator};
        if (not guard) { return StepReport::make_from_stopped(); }
        const auto report = m_operation_scheduling->executeOne(port);
        m_operation_coordinator.reportErrorCode(report.getErrorCode());
        return report;
    }
    bool canWaitOwner(bool assist_shared) const noexcept
    {
        if (this->isStopped()) { return true; }
        if (m_operation_coordinator.isStopRequested() or m_operation_coordinator.isFinished()
            or (m_operation_scope.isClosedAndEmpty() and not m_runtime_stopped)) {
            return false;
        }
        return (not assist_shared and m_workers_started) or m_operation_scheduling->isSharedIdle();
    }
    bool canWaitPort(std::size_t port) const noexcept
    {
        return this->isStopped() or m_operation_coordinator.isStopRequested()
            or m_operation_scheduling->isPortIdle(port);
    }
private:
    Signal m_context_signal;
    Coordinator m_operation_coordinator {m_context_signal};
    details::OperationScope m_operation_scope {m_context_signal};
    std::optional<Scheduling> m_operation_scheduling;
    std::uint32_t m_domain_id = 0;
    std::atomic<bool> m_stopped {false};
    bool m_workers_started = false;
    bool m_runtime_stopped = false;
};

using OperationContext = BasicOperationContext<>;

template <typename Context = OperationContext>
ContextStorageRequirements OperationContextInfo::getStorageRequirements() const noexcept
{ return Context::get_storage_requirements(*this); }

} // namespace lcf::async
