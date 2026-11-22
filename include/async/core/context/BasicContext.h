#pragma once

#include <async/config/macros.h>
#include <async/core/context/ContextInfo.h>
#include <async/core/context/declarations/concepts.h>
#include <async/core/context/ExecutionPort.h>
#include <async/core/context/SubmissionPort.h>
#include <async/core/context/details/ContextSchedulingRuntime.h>
#include <async/core/context/details/ContextCoordinator.h>
#include <async/core/context/details/ContextSignal.h>
#include <async/core/declarations/structs.h>
#include <async/core/notify/SignalNotifier.h>
#include <async/core/operation/SpawnHandle.h>
#include <async/core/service/ServiceHost.h>
#include <async/core/executable/AnyExecutableRef.h>
#include <async/core/scheduling/SchedulingRecord.h>
#include <async/core/queue/intrusive/mpmc/Queue.h>
#include <async/core/driver/dispatcher/BasicDispatcher.h>
#include <async/core/driver/executor/BasicExecutor.h>
#include <async/core/sink/SubmissionSink.h>
#include <async/core/sink/ExecuteExecutableSink.h>
#include <async/core/sink/CancelExecutableSink.h>

#include <atomic>
#include <cassert>
#include <condition_variable>
#include <optional>
#include <thread>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

struct DefaultContextComponents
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

template <typename Components = DefaultContextComponents>
requires context_components_c<Components>
class BasicContext
{
    template <typename, bool> friend class ExecutionPort;
    using ThreadHandle = typename Components::thread_handle_t;
    using Signal = details::ContextSignal;
    using Notifier = notify::SignalNotifier<Signal>;
    using Coordinator = details::ContextCoordinator<Signal>;
    struct ServiceNotifier
    {
        Signal & m_signal;
        void notifyOne() const noexcept { m_signal.wakeOwner(); }
        void notifyAll() const noexcept { m_signal.notifyAll(); }
    };
    using Services = ServiceHost<ServiceNotifier>;
    using Runtime = details::ContextSchedulingRuntime<Components, Coordinator, Notifier, Services>;
    using SharedSubmissionPort = SubmissionPort<typename Runtime::submission_endpoint_t, false>;
    using LocalSubmissionPort = SubmissionPort<typename Runtime::submission_endpoint_t, true>;
    using OwnerExecutionPort = ExecutionPort<BasicContext, true>;
    using LocalExecutionPort = ExecutionPort<BasicContext, false>;
public:
    static ContextStorageRequirements get_storage_requirements(const ContextInfo & info) noexcept
    {
        const auto [runtime_size, runtime_alignment] = Runtime::get_storage_requirements(info)
            + Services::get_storage_requirements(info.getServiceCapacity());
        const auto [worker_size, worker_alignment] = Runtime::get_worker_storage_requirements(info);
        return {runtime_size, runtime_alignment, worker_size, worker_alignment};
    }
public:
    ~BasicContext() noexcept
    {
        (void)this->shutdown();
        if (m_runtime and not m_closed.load(std::memory_order_acquire)) { std::terminate(); }
    }
    BasicContext() = default;
    BasicContext(const BasicContext &) = delete;
    BasicContext(BasicContext &&) = delete;
    BasicContext & operator=(const BasicContext &) = delete;
    BasicContext & operator=(BasicContext &&) = delete;
public:
    std::error_code create(ContextInfo info) noexcept
    {
        if (m_runtime) { return std::make_error_code(std::errc::operation_in_progress); }
        if (not info.isValid()) { return std::make_error_code(std::errc::invalid_argument); }
        try {
            m_runtime.emplace(info, m_coordinator, Notifier {m_signal}, m_services);
        } catch (const std::bad_alloc &) { return std::make_error_code(std::errc::not_enough_memory); }
        catch (const std::length_error &) { return std::make_error_code(std::errc::value_too_large); }
        catch (const std::system_error & exception) { return exception.code(); }
        catch (...) { return errc::unexpected_exception; }
        if (const auto ec = m_services.create(info.getServiceCapacity(), info.getRuntimeMemoryResource(), info.getServices())) {
            m_runtime.reset();
            return ec;
        }
        m_domain = info.getDomainId();
        m_operations.configure(info.getOperationMemoryResource());
        return {};
    }
    SharedSubmissionPort getSubmissionPort() noexcept
    {
        auto & endpoint = m_runtime->getSharedSubmissionEndpoint();
        return SharedSubmissionPort {endpoint, m_domain, endpoint.getPriority()};
    }
    LocalSubmissionPort getSubmissionPort(PortToken token) noexcept
    {
        assert(token.getDomainId() == m_domain);
        auto & endpoint = m_runtime->getLocalSubmissionEndpoint(token.getIndex());
        return LocalSubmissionPort {endpoint, token, endpoint.getPriority()};
    }
    OwnerExecutionPort getExecutionPort() noexcept { return OwnerExecutionPort {*this}; }
    SpawnHandle getSpawnHandle() noexcept { return SpawnHandle {m_operations}; }
    LocalExecutionPort getExecutionPort(PortToken token) noexcept
    {
        assert(token.getDomainId() == m_domain);
        return LocalExecutionPort {*this, token.getIndex()};
    }
    template <service_c Service>
    std::error_code registerService(Service & service) noexcept { return m_services.registerService(AnyServiceRef {service}); }
    bool isClosed() const noexcept { return m_closed.load(std::memory_order_acquire); }
    ServiceHandle::clock_t::time_point getServiceWakeTime() const noexcept { return this->isClosed() ? ServiceHandle::clock_t::time_point::max() : m_services.getWakeTime(); }
    ExecutionReport driveOne() noexcept { return this->stepOwner(false); }
    template <thread_launcher_c<ThreadHandle> Launcher = ThreadLauncher<ThreadHandle>>
    std::error_code start(Launcher launcher = {}) noexcept
    {
        if (not m_runtime or this->isClosed()) { return std::make_error_code(std::errc::operation_not_permitted); }
        if (const auto ec = this->bindDriverThread()) { return ec; }
        return this->startForDriver(launcher);
    }
    template <thread_launcher_c<ThreadHandle> Launcher = ThreadLauncher<ThreadHandle>>
    std::error_code run(Launcher launcher = {}) noexcept
    {
        {
            const std::lock_guard lock {m_lifecycle_mutex};
            if (not m_runtime or m_running or m_closed.load(std::memory_order_acquire) or not this->bindDriverThreadLocked()) {
                return std::make_error_code(std::errc::operation_not_permitted);
            }
            m_running = true;
        }
        (void)this->startForDriver(launcher);
        this->driveUntilClosed();
        const std::lock_guard lock {m_lifecycle_mutex};
        m_running = false;
        m_lifecycle_condition.notify_all();
        return m_coordinator.getErrorCode();
    }
    void closeSubmissions() noexcept
    {
        m_operations.close();
        if (not m_submission_close_requested.exchange(true, std::memory_order_acq_rel)) { m_signal.notifyAll(); }
    }
    void requestStopProcessing() noexcept
    {
        m_operations.close();
        m_coordinator.requestStop();
    }
    bool isEmpty() const noexcept { return m_coordinator.isEmpty() and m_operations.isEmpty(); }
    std::error_code shutdown() noexcept
    {
        if (not m_runtime) { return {}; }
        this->requestStopProcessing();
        {
            std::unique_lock lock {m_lifecycle_mutex};
            if (m_running and m_driver_thread != std::this_thread::get_id()) {
                m_lifecycle_condition.wait(lock, [this] { return not m_running; });
            }
            if (m_closed.load(std::memory_order_acquire)) { return m_coordinator.getErrorCode(); }
            if (not this->bindDriverThreadLocked()) { return std::make_error_code(std::errc::operation_not_permitted); }
        }
        this->driveUntilClosed();
        return m_coordinator.getErrorCode();
    }
private:
    bool bindDriverThreadLocked() noexcept
    {
        const auto current = std::this_thread::get_id();
        if (m_driver_thread == std::thread::id {}) { m_driver_thread = current; }
        return m_driver_thread == current;
    }
    std::error_code bindDriverThread() noexcept
    {
        const std::lock_guard lock {m_lifecycle_mutex};
        return this->bindDriverThreadLocked() ? std::error_code {} : std::make_error_code(std::errc::operation_not_permitted);
    }
    void stopRuntime() noexcept
    {
        if (m_runtime_stopped) { return; }
        m_operations.close();
        m_coordinator.closeSubmissions();
        m_coordinator.requestStop();
        m_runtime->joinWorkers();
        m_coordinator.waitForExecutions();
        m_runtime->cancelRemaining();
        m_runtime_stopped = true;
    }
    ExecutionReport finish(std::uint64_t executed_count) noexcept
    {
        this->stopRuntime();
        m_closed.store(true, std::memory_order_release);
        m_signal.notifyAll();
        if (const auto ec = m_coordinator.getErrorCode()) { return ExecutionReport::make_from_error_code(ec, executed_count); }
        return ExecutionReport::make_from_stopped(executed_count);
    }
    bool isClosing() const noexcept
    { return m_submission_close_requested.load(std::memory_order_acquire) or m_coordinator.isStopRequested(); }
    std::error_code enableServicesForDriver() noexcept
    {
        if (m_owner_started or this->isClosing()) { return {}; }
        m_owner_started = true;
        return m_services.enable(this->getSpawnHandle());
    }
    template <typename Launcher>
    std::error_code startForDriver(Launcher & launcher) noexcept
    {
        auto ec = this->enableServicesForDriver();
        if (not ec and not m_coordinator.isStopRequested() and not m_workers_started and m_runtime->hasWorkers()) {
            ec = m_runtime->startWorkers(launcher);
            m_workers_started = not ec;
        }
        m_coordinator.reportErrorCode(ec);
        return m_coordinator.getErrorCode();
    }
    void waitForWork() noexcept { m_signal.waitUntil(m_services.getWakeTime()); }
    void driveUntilClosed() noexcept
    {
        m_services.closeRegistration();
        while (not m_closed.load(std::memory_order_acquire)) {
            const ExecutionReport report = this->driveOwnerOnce(true);
            if (not report.isSucceeded() and not this->isClosed()) { this->waitForWork(); }
        }
    }
    ExecutionReport executeOne(std::size_t port_index) noexcept
    {
        if (not m_runtime) { return ExecutionReport::make_from_stopped(); }
        m_services.closeRegistration();
        const details::ExecutionGuard guard {m_coordinator};
        if (not guard) { return ExecutionReport::make_from_stopped(); }
        const ExecutionReport report = m_runtime->executeOne(port_index);
        m_coordinator.reportErrorCode(report.getErrorCode());
        return report;
    }
    ExecutionReport stepOwner(bool execute_shared) noexcept
    {
        if (not m_runtime or this->isClosed()) { return ExecutionReport::make_from_stopped(); }
        if (const auto ec = this->bindDriverThread()) { return ExecutionReport::make_from_error_code(ec); }
        const auto ec = this->enableServicesForDriver();
        m_coordinator.reportErrorCode(ec);
        const auto report = this->driveOwnerOnce(execute_shared);
        return ec and not report.isFailed()
            ? ExecutionReport::make_from_error_code(ec, report.getExecutedCount()) : report;
    }
    ExecutionReport driveOwnerOnce(bool execute_shared) noexcept
    {
        if (this->isClosing()) {
            m_operations.close();
            m_services.requestStop();
            // Started operations may still submit continuations during a graceful close.
            if (m_services.isStopped() and m_operations.isEmpty()) { m_coordinator.closeSubmissions(); }
        }
        const auto ec = m_services.driveOne();
        const bool failed = ec and ec != errc::no_work;
        if (failed) { m_coordinator.reportErrorCode(ec); }
        const bool execute_work = not m_coordinator.isStopRequested() and (execute_shared or not m_workers_started);
        const ExecutionReport execution = execute_work ? m_runtime->executeOne() : ExecutionReport {};
        m_coordinator.reportErrorCode(execution.getErrorCode());
        if (m_coordinator.isStopRequested()) { this->stopRuntime(); }
        if ((m_runtime_stopped or m_coordinator.isFinished()) and m_services.isStopped() and m_operations.isEmpty()) {
            return this->finish(execution.getExecutedCount());
        }
        if (failed) { return ExecutionReport::make_from_error_code(ec); }
        if (not ec and execution.getResult() == ExecutionResult::eIdle) { return ExecutionReport::make_from_succeeded(); }
        return execution;
    }
private:
    Signal m_signal;
    Coordinator m_coordinator {m_signal};
    Services m_services {ServiceNotifier {m_signal}};
    std::optional<Runtime> m_runtime;
    details::OperationRuntime m_operations {m_signal};
    std::uint32_t m_domain = 0;
    std::atomic<bool> m_submission_close_requested {false};
    std::atomic<bool> m_closed {false};
    std::mutex m_lifecycle_mutex;
    std::condition_variable m_lifecycle_condition;
    std::thread::id m_driver_thread;
    bool m_running = false;
    bool m_owner_started = false;
    bool m_workers_started = false;
    bool m_runtime_stopped = false;
};

using Context = BasicContext<>;
template <typename ContextType = Context>
ContextStorageRequirements ContextInfo::getStorageRequirements() const noexcept
{
    return ContextType::get_storage_requirements(*this);
}

} // namespace lcf::async
