#pragma once

#include <async/config/macros.h>
#include <async/core/context/ContextInfo.h>
#include <async/core/context/declarations/concepts.h>
#include <async/core/context/ExecutionPort.h>
#include <async/core/context/SubmissionPort.h>
#include <async/core/context/details/ContextSchedulingRuntime.h>
#include <async/core/context/details/ContextCoordinator.h>
#include <async/core/declarations/structs.h>
#include <async/core/context/details/ResourceObject.h>
#include <async/core/notify/declarations/concepts.h>
#include <async/core/notify/EventPumpSignal.h>
#include <async/core/notify/SemaphoreEvent.h>
#include <async/core/notify/SignalNotifier.h>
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
#include <thread>
#include <type_traits>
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

template <typename Components = DefaultContextComponents, typename PumpStorage = notify::SemaphoreEvent>
requires context_components_c<Components, PumpStorage>
class BasicContext
{
    template <typename, bool>
    friend class ExecutionPort;
    using EventPump = std::remove_reference_t<PumpStorage>;
    using ThreadHandle = typename Components::thread_handle_t;
    using Signal = notify::EventPumpSignal<EventPump>;
    using Notifier = notify::SignalNotifier<Signal>;
    using Coordinator = details::ContextCoordinator<Signal>;
    using Runtime = details::ContextSchedulingRuntime<Components, Coordinator, Notifier>;
    using SharedSubmissionPort = SubmissionPort<typename Runtime::submission_endpoint_t>;
    using LocalSubmissionPort = SubmissionPort<typename Runtime::submission_endpoint_t, true>;
    using OwnerPort = ExecutionPort<BasicContext, true>;
    using LocalPort = ExecutionPort<BasicContext, false>;
public:
    static ContextStorageRequirements get_storage_requirements(const ContextInfo & info) noexcept
    {
        const auto [runtime_size, runtime_alignment] = StorageRequirements::for_type<Runtime>()
            + Runtime::get_storage_requirements(info)
            + ServiceHost<EventPump>::get_storage_requirements(info.getServiceCapacity());
        const auto [worker_size, worker_alignment] = Runtime::get_worker_storage_requirements(info);
        return {runtime_size, runtime_alignment, worker_size, worker_alignment};
    }
public:
    ~BasicContext() noexcept
    {
        (void)this->shutdown();
        if (m_runtime and not m_closed.load(std::memory_order_acquire)) { std::terminate(); }
    }
    BasicContext() requires std::default_initializable<PumpStorage> = default;
    explicit BasicContext(EventPump & pump) noexcept requires std::is_lvalue_reference_v<PumpStorage> : m_event_pump(pump) {}
    template <typename... Args>
    requires (not std::is_reference_v<PumpStorage>) and std::constructible_from<EventPump, Args...>
    explicit BasicContext(std::in_place_t, Args &&... args) : m_event_pump(std::forward<Args>(args)...) {}
    BasicContext(const BasicContext &) = delete;
    BasicContext(BasicContext &&) = delete;
    BasicContext & operator=(const BasicContext &) = delete;
    BasicContext & operator=(BasicContext &&) = delete;
public:
    std::error_code create(ContextInfo info) noexcept
    {
        if (m_runtime) { return std::make_error_code(std::errc::operation_in_progress); }
        if (not info.isValid() or info.getDispatcherCount() == 0) { return std::make_error_code(std::errc::invalid_argument); }
        try {
            auto & resource = info.getRuntimeMemoryResource();
            auto runtime = details::make_resource_object<Runtime>(resource, info, m_coordinator, Notifier {m_signal});
            if (const auto ec = m_services.create(info.getServiceCapacity(), resource)) { return ec; }
            m_domain = info.getDomainId();
            m_runtime = std::move(runtime);
        } catch (const std::bad_alloc &) { return std::make_error_code(std::errc::not_enough_memory); }
        catch (const std::length_error &) { return std::make_error_code(std::errc::value_too_large); }
        catch (const std::system_error & exception) { return exception.code(); }
        catch (...) { return errc::unexpected_exception; }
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
    OwnerPort getExecutionPort() noexcept { return OwnerPort {*this}; }
    LocalPort getExecutionPort(PortToken token) noexcept
    {
        assert(token.getDomainId() == m_domain);
        return LocalPort {*this, token.getIndex()};
    }
    template <service_c Service>
    std::error_code registerService(Service & service) noexcept
    { return m_services.registerService(AnyServiceRef {service}); }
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
        auto ec = this->enableServicesForDriver();
        if (not ec and not m_coordinator.isStopRequested()) { ec = m_runtime->startWorkers(launcher); }
        m_coordinator.reportErrorCode(ec);
        this->driveUntilClosed();
        const std::lock_guard lock {m_lifecycle_mutex};
        m_running = false;
        m_lifecycle_condition.notify_all();
        return m_coordinator.getErrorCode();
    }
    void closeSubmissions() noexcept
    {
        if (not m_submission_close_requested.exchange(true, std::memory_order_acq_rel)) { m_signal.notifyAll(); }
    }
    void requestStopProcessing() noexcept
    { m_coordinator.requestStop(); }
    bool isEmpty() const noexcept { return m_coordinator.isEmpty(); }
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
    ExecutionReport finish(std::uint64_t executed_count) noexcept
    {
        m_coordinator.closeSubmissions();
        m_coordinator.requestStop();
        m_runtime->joinWorkers();
        m_coordinator.waitForExecutions();
        m_runtime->cancelRemaining();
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
        return m_services.enable();
    }
    std::error_code waitForEvents() noexcept
    {
        const auto ec = m_event_pump.waitUntil(m_services.getWakeTime());
        m_coordinator.reportErrorCode(ec);
        return ec;
    }
    void driveUntilClosed() noexcept
    {
        m_services.closeRegistration();
        while (not m_closed.load(std::memory_order_acquire)) {
            const ExecutionReport report = this->driveOwnerOnce();
            if (not report.isSucceeded() and not m_closed.load(std::memory_order_acquire)) { (void)this->waitForEvents(); }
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
    ExecutionReport executeOne() noexcept
    {
        if (not m_runtime or m_closed.load(std::memory_order_acquire)) { return ExecutionReport::make_from_stopped(); }
        if (const auto ec = this->bindDriverThread()) { return ExecutionReport::make_from_error_code(ec); }
        if (const auto ec = this->enableServicesForDriver()) {
            m_coordinator.reportErrorCode(ec);
            this->driveUntilClosed();
            return ExecutionReport::make_from_error_code(ec);
        }
        return this->driveOwnerOnce();
    }
    std::error_code driveEventsAndServices() noexcept
    {
        const auto event_ec = m_event_pump.driveOne();
        const auto service_ec = m_services.driveOne();
        if (event_ec and event_ec != errc::no_work) { return event_ec; }
        return service_ec == errc::no_work ? event_ec : service_ec;
    }
    ExecutionReport driveOwnerOnce() noexcept
    {
        if (this->isClosing()) {
            m_services.requestStop();
            if (m_services.isStopped()) { m_coordinator.closeSubmissions(); }
        }
        const auto ec = this->driveEventsAndServices();
        const bool failed = ec and ec != errc::no_work;
        if (failed) { m_coordinator.reportErrorCode(ec); }
        const ExecutionReport execution = m_coordinator.isStopRequested() ? ExecutionReport {} : m_runtime->executeOne();
        m_coordinator.reportErrorCode(execution.getErrorCode());
        if ((m_coordinator.isStopRequested() or m_coordinator.isFinished()) and m_services.isStopped()) {
            return this->finish(execution.getExecutedCount());
        }
        if (failed) { return ExecutionReport::make_from_error_code(ec); }
        if (not ec and execution.getResult() == ExecutionResult::eIdle) { return ExecutionReport::make_from_succeeded(); }
        return execution;
    }
private:
    PumpStorage m_event_pump;
    Signal m_signal {m_event_pump};
    Coordinator m_coordinator {m_signal};
    ServiceHost<EventPump> m_services {m_event_pump};
    details::ResourceObject<Runtime> m_runtime;
    std::uint32_t m_domain = 0;
    std::atomic<bool> m_submission_close_requested {false};
    std::atomic<bool> m_closed {false};
    std::mutex m_lifecycle_mutex;
    std::condition_variable m_lifecycle_condition;
    std::thread::id m_driver_thread;
    bool m_running = false;
    bool m_owner_started = false;
};

template <notify::event_pump_c Pump>
BasicContext(Pump &) -> BasicContext<DefaultContextComponents, Pump &>;

using Context = BasicContext<>;
template <typename ContextType = Context>
ContextStorageRequirements ContextInfo::getStorageRequirements() const noexcept
{
    return ContextType::get_storage_requirements(*this);
}

} // namespace lcf::async
