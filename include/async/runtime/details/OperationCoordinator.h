#pragma once

#include <async/core/driver/declarations/structs.h>
#include <async/core/notify/declarations/concepts.h>
#include <async/core/sink/declarations/concepts.h>
#include <async/runtime/details/ActivityGate.h>

#include <atomic>
#include <cassert>
#include <cstdint>
#include <memory>
#include <system_error>

namespace lcf::async::details {

template <notify::signal_c Signal>
class OperationCoordinator
{
    enum class ErrorState : std::uint8_t { eNone, eWriting, eReady };
public:
    using observation_t = typename Signal::observation_t;
public:
    ~OperationCoordinator() noexcept = default;
    OperationCoordinator() = delete;
    explicit OperationCoordinator(Signal & signal) noexcept : m_signal_p(std::addressof(signal)) {}
    OperationCoordinator(const OperationCoordinator &) = delete;
    OperationCoordinator(OperationCoordinator &&) = delete;
    OperationCoordinator & operator=(const OperationCoordinator &) = delete;
    OperationCoordinator & operator=(OperationCoordinator &&) = delete;
public:
    template <rejecting_sink_c Sink>
    std::error_code trySubmit(Sink & sink, typename Sink::value_t & record) noexcept
    {
        std::error_code ec {};
        const bool entered = m_submissions.tryRun([&] noexcept {
            // A worker can complete the record before receive() returns.
            m_outstanding.fetch_add(1, std::memory_order_acq_rel);
            ec = sink.receive(record);
            if (ec) { this->complete(); }
        });
        if (not entered) { return std::make_error_code(std::errc::operation_canceled); }
        return ec;
    }
    template <typename Action>
    StepReport execute(Action && action) noexcept
    {
        StepReport report = StepReport::make_from_stopped();
        (void)m_executions.tryRun([&] noexcept {
            report = action();
            this->reportErrorCode(report.getErrorCode());
        });
        return report;
    }
    bool tryAcquireActivity() noexcept
    {
        return m_submissions.tryRun([this] noexcept {
            m_outstanding.fetch_add(1, std::memory_order_acq_rel);
        });
    }
    void complete() noexcept
    {
        const std::uint64_t previous = m_outstanding.fetch_sub(1, std::memory_order_acq_rel);
        assert(previous > 0);
        if (previous == 1) { m_signal_p->notifyAll(); }
    }
    void requestStop() noexcept
    {
        const bool submissions_closed = m_submissions.close();
        const bool executions_closed = m_executions.close();
        if (submissions_closed or executions_closed) { m_signal_p->notifyAll(); }
    }
    bool isStopRequested() const noexcept { return m_executions.isClosed(); }
    void waitForSubmissions() noexcept { m_submissions.closeAndWait(); }
    void waitForExecutions() noexcept { m_executions.closeAndWait(); }
    void reportErrorCode(std::error_code ec) noexcept
    {
        if (not ec) { return; }
        ErrorState expected = ErrorState::eNone;
        if (m_error_state.compare_exchange_strong(expected, ErrorState::eWriting,
                std::memory_order_acq_rel, std::memory_order_relaxed)) {
            m_error_code = ec;
            m_error_state.store(ErrorState::eReady, std::memory_order_release);
            m_error_state.notify_all();
        }
        this->requestStop();
    }
    std::error_code getErrorCode() const noexcept
    {
        ErrorState state = m_error_state.load(std::memory_order_acquire);
        if (state == ErrorState::eNone) { return {}; }
        while (state == ErrorState::eWriting) {
            m_error_state.wait(ErrorState::eWriting, std::memory_order_acquire);
            state = m_error_state.load(std::memory_order_acquire);
        }
        return m_error_code;
    }
    bool isEmpty() const noexcept { return m_outstanding.load(std::memory_order_acquire) == 0; }
    bool isFinished() const noexcept { return m_submissions.isClosedAndQuiescent() and this->isEmpty(); }
    observation_t observe() const noexcept { return m_signal_p->observe(); }
    void wait(observation_t observed) const noexcept { m_signal_p->wait(observed); }
private:
    Signal * m_signal_p;
    ActivityGate m_submissions;
    ActivityGate m_executions;
    std::atomic<std::uint64_t> m_outstanding {0};
    std::atomic<ErrorState> m_error_state {ErrorState::eNone};
    std::error_code m_error_code {};
};

} // namespace lcf::async::details
