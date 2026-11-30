#pragma once

#include <async/config/macros.h>
#include <async/core/EnumFlags.h>
#include <async/core/error.h>
#include <async/core/notify/SignalNotifier.h>
#include <async/execution/scope.h>
#include <async/queue/intrusive/PairingHeap.h>
#include <async/queue/intrusive/mpmc/Queue.h>
#include <async/runtime/ExecutionPort.h>
#include <async/runtime/RuntimeScopeToken.h>
#include <async/runtime/SubmissionPort.h>
#include <async/runtime/declarations/concepts.h>
#include <async/runtime/declarations/create_info.h>
#include <async/runtime/details/ContextSignal.h>
#include <async/runtime/details/OperationCoordinator.h>
#include <async/runtime/details/OperationEngine.h>
#include <async/runtime/details/TimedEngine.h>
#include <async/runtime/scheduling/SchedulerHandle.h>

#include <atomic>
#include <cassert>
#include <cstdint>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <
    typename ThreadHandle = std::thread,
    template <typename> typename SubmissionQueue = queue::intrusive::mpmc::Queue,
    template <typename> typename ExecutionQueue = SubmissionQueue,
    template <typename, typename> typename TimedQueue = queue::intrusive::PairingHeap>
requires runtime_context_components_c<ThreadHandle, SubmissionQueue, ExecutionQueue, TimedQueue>
class BasicRuntimeContext
{
    template <typename, bool> friend class ExecutionPort;
    using Signal = details::ContextSignal;
    using Notifier = notify::SignalNotifier<Signal>;
    using Coordinator = details::OperationCoordinator<Signal>;
    using TimedEngine = details::TimedEngine<TimedQueue, Signal>;
    using OperationEngine = details::OperationEngine<ThreadHandle, SubmissionQueue, ExecutionQueue, Coordinator, Notifier>;
    using SharedSubmissionPort = SubmissionPort<typename OperationEngine::submission_sink_t, false>;
    using LocalSubmissionPort = SubmissionPort<typename OperationEngine::submission_sink_t, true>;
    using SharedExecutionPort = ExecutionPort<BasicRuntimeContext, true>;
    using LocalExecutionPort = ExecutionPort<BasicRuntimeContext, false>;
    using InlineTimedScheduler = TimedSchedulerHandle<TimedEngine, void>;

    enum class State : std::uint8_t
    {
        eNone = 0,
        eWorkersStarted = 1u << 0,
        eRuntimeStopped = 1u << 1,
    };

    static void wake_waiters(void * timed_p) noexcept { static_cast<TimedEngine *>(timed_p)->wakeWaiters(); }
    static const RuntimeContextInfo & validate_info(const RuntimeContextInfo & info)
    {
        if (not info.isValid()) { throw std::invalid_argument("Invalid RuntimeContextInfo"); }
        return info;
    }
public:
    using clock_t = typename TimedEngine::clock_t;
public:
    static ContextStorageRequirements get_storage_requirements(const RuntimeContextInfo & info) noexcept
    {
        const auto [runtime_size, runtime_alignment] = OperationEngine::get_storage_requirements(info);
        const auto [worker_size, worker_alignment] = OperationEngine::get_worker_storage_requirements(info);
        return {runtime_size, runtime_alignment, worker_size, worker_alignment};
    }
    static std::error_code emplace(std::optional<BasicRuntimeContext> & slot, RuntimeContextInfo info) noexcept
    {
        if (slot.has_value()) { return std::make_error_code(std::errc::operation_in_progress); }
        if (not info.isValid()) { return std::make_error_code(std::errc::invalid_argument); }
        try {
            slot.emplace(std::move(info));
        } catch (const std::bad_alloc &) { return std::make_error_code(std::errc::not_enough_memory); }
        catch (const std::length_error &) { return std::make_error_code(std::errc::value_too_large); }
        catch (const std::system_error & error) { return error.code() ? error.code() : errc::unexpected_exception; }
        catch (...) { return errc::unexpected_exception; }
        return {};
    }
public:
    ~BasicRuntimeContext() noexcept { (void)this->drain(); }
    BasicRuntimeContext() = delete;
    explicit BasicRuntimeContext(RuntimeContextInfo info) :
        m_context_signal(std::addressof(m_timed_engine), &wake_waiters, info.getWakeTarget()),
        m_operation_coordinator(m_context_signal),
        m_timed_engine(m_context_signal),
        m_operation_engine(validate_info(info), m_operation_coordinator, Notifier {m_context_signal}),
        m_domain_id(info.getDomainId()) {}
    BasicRuntimeContext(const BasicRuntimeContext &) = delete;
    BasicRuntimeContext(BasicRuntimeContext &&) = delete;
    BasicRuntimeContext & operator=(const BasicRuntimeContext &) = delete;
    BasicRuntimeContext & operator=(BasicRuntimeContext &&) = delete;
public:
    template <thread_launcher_c<ThreadHandle> Launcher = ThreadLauncher<ThreadHandle>>
    std::error_code start(Launcher launcher = {}) noexcept
    {
        if (m_operation_coordinator.isStopRequested()) {
            return std::make_error_code(std::errc::operation_not_permitted);
        }
        if (not m_state_flags.test(State::eWorkersStarted) and m_operation_engine.hasWorkers()) {
            const auto ec = m_operation_engine.startWorkers(launcher);
            if (not ec) { m_state_flags.set(State::eWorkersStarted); }
            m_operation_coordinator.reportErrorCode(ec);
        }
        return m_operation_coordinator.getErrorCode();
    }
    SharedSubmissionPort getSubmissionPort() noexcept
    {
        auto & sink = m_operation_engine.getSharedSubmissionSink();
        return SharedSubmissionPort {sink, m_domain_id, sink.getPriority()};
    }
    LocalSubmissionPort getSubmissionPort(PortToken port_token) noexcept
    {
        assert(port_token.getDomainId() == m_domain_id);
        auto & sink = m_operation_engine.getLocalSubmissionSink(port_token.getIndex());
        return LocalSubmissionPort {sink, port_token, sink.getPriority()};
    }
    SharedExecutionPort getExecutionPort() noexcept { return SharedExecutionPort {*this}; }
    LocalExecutionPort getExecutionPort(PortToken port_token) noexcept
    {
        assert(port_token.getDomainId() == m_domain_id);
        return LocalExecutionPort {*this, port_token.getIndex()};
    }
    InlineTimedScheduler getTimedScheduler() noexcept { return InlineTimedScheduler {m_timed_engine}; }
    template <record_scheduler_c TargetScheduler>
    TimedSchedulerHandle<TimedEngine, TargetScheduler> getTimedScheduler(TargetScheduler target_scheduler) noexcept
    { return TimedSchedulerHandle<TimedEngine, TargetScheduler> {m_timed_engine, std::move(target_scheduler)}; }
    exec::inplace_stop_token getStopToken() const noexcept { return m_stop_source.get_token(); }
    RuntimeScopeToken getScopeToken() noexcept { return RuntimeScopeToken {m_operation_coordinator, m_stop_source.get_token()}; }
    StepReport driveOne() noexcept { return this->stepOwner(false); }
    bool isIdle() const noexcept { return m_timed_engine.isEmpty() and m_operation_coordinator.isEmpty(); }
    bool isStopped() const noexcept { return m_stopped.load(std::memory_order_acquire); }
    bool isStopRequested() const noexcept { return m_operation_coordinator.isStopRequested(); }
    bool canWait() const noexcept { return this->canWaitOwner(false); }
    clock_t::time_point getWakeTime() const noexcept
    {
        if (this->isStopped()) { return clock_t::time_point::max(); }
        if (this->isStopRequested() or (not m_state_flags.test(State::eWorkersStarted) and not m_operation_engine.isSharedIdle())) {
            return clock_t::time_point::min();
        }
        return m_timed_engine.getWakeTime();
    }
    std::error_code waitUntil(clock_t::time_point deadline = clock_t::time_point::max()) noexcept
    {
        const auto observed = m_context_signal.observe();
        if (this->isStopped() or not this->canWait()) { return {}; }
        return m_timed_engine.waitUntil(deadline, observed);
    }
    void wake() noexcept { m_timed_engine.wake(); }
    std::error_code getErrorCode() const noexcept { return m_operation_coordinator.getErrorCode(); }
    void requestStop() noexcept
    {
        m_timed_engine.close();
        m_operation_coordinator.requestStop();
    }
    std::error_code drain() noexcept
    {
        if (this->isStopped()) { return this->getErrorCode(); }
        this->requestStop();
        while (not this->isStopped()) {
            const auto observed = m_context_signal.observe();
            if (this->driveOne().isIdle()) { m_context_signal.wait(observed); }
        }
        return this->getErrorCode();
    }
private:
    void stopRuntime() noexcept
    {
        if (m_state_flags.test(State::eRuntimeStopped)) { return; }
        this->requestStop();
        m_operation_coordinator.waitForSubmissions();
        m_operation_engine.joinWorkers();
        m_operation_coordinator.waitForExecutions();
        m_timed_engine.cancelRemaining();
        m_operation_engine.cancelRemaining();
        m_stop_source.request_stop();
        m_state_flags.set(State::eRuntimeStopped);
    }
    StepReport stepOwner(bool execute_shared) noexcept
    {
        if (this->isStopped()) { return StepReport::make_from_stopped(); }
        StepReport report {};
        if (not this->isStopRequested()) {
            report = m_timed_engine.driveOne();
            // Assist with shared work only when requested via ExecutionPort or when no workers are running.
            if (report.isIdle() and (execute_shared or not m_state_flags.test(State::eWorkersStarted))) {
                report = m_operation_engine.executeOne();
            }
            m_operation_coordinator.reportErrorCode(report.getErrorCode());
        }
        if (this->isStopRequested()) {
            this->stopRuntime();
            if (this->isIdle()) {
                m_stopped.store(true, std::memory_order_release);
                m_context_signal.notifyAll();
                if (const auto ec = this->getErrorCode()) {
                    return StepReport::make_from_error_code(ec, report.getCount());
                }
                return StepReport::make_from_stopped(report.getCount());
            }
        }
        return report;
    }
    StepReport executeOne(std::size_t port) noexcept
    { return m_operation_coordinator.execute([&] noexcept { return m_operation_engine.executeOne(port); }); }
    bool canWaitOwner(bool assist_shared) const noexcept
    {
        if (this->isStopped()) { return true; }
        if (this->isStopRequested() or not m_timed_engine.canWait()) { return false; }
        return (not assist_shared and m_state_flags.test(State::eWorkersStarted)) or m_operation_engine.isSharedIdle();
    }
    bool canWaitPort(std::size_t port) const noexcept
    {
        return this->isStopped() or this->isStopRequested()
            or m_operation_engine.isPortIdle(port);
    }
private:
    Signal m_context_signal;
    Coordinator m_operation_coordinator;
    TimedEngine m_timed_engine;
    exec::inplace_stop_source m_stop_source {};
    OperationEngine m_operation_engine;
    std::uint32_t m_domain_id;
    std::atomic<bool> m_stopped {false};
    EnumFlags<State> m_state_flags = State::eNone;
};

using RuntimeContext = BasicRuntimeContext<>;

template <typename Context = RuntimeContext>
ContextStorageRequirements RuntimeContextInfo::getStorageRequirements() const noexcept
{ return Context::get_storage_requirements(*this); }

} // namespace lcf::async
