#pragma once

#include <async/config/macros.h>
#include <async/core/executable/AnyExecutableRef.h>
#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/execution/scope.h>
#include <async/protocol.h>
#include <async/runtime/details/OperationStopBox.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <system_error>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

enum class EventEnqueueOutcome : std::uint8_t
{
    eWaiting,
    eReady,
    eClosed,
    eBusy,
};

struct alignas(std::max<std::size_t>(4, alignof(AnyExecutableRef))) EventWaitNode
{
    AnyExecutableRef m_executable;
};
static_assert(alignof(EventWaitNode) >= 4);

using EventWaitCompletions = protocols::completion_signatures<
    exec::set_value_t(), exec::set_error_t(std::error_code), exec::set_stopped_t()>;

template <typename Signal, receiver_of_c<EventWaitCompletions> Receiver>
class EventWaitOperation
{
    enum class GateState : std::uint8_t { eArming, eArmed, eValue, eStopped };
    using StopToken = std::remove_cvref_t<exec::stop_token_of_t<exec::env_of_t<Receiver>>>;
    using StopBox = OperationStopBox<StopToken, EventWaitOperation>;
    friend StopBox;
private:
    static void on_execute(void * state_p) noexcept { static_cast<EventWaitOperation *>(state_p)->finish(GateState::eValue); }
    static void on_cancel(void * state_p) noexcept { static_cast<EventWaitOperation *>(state_p)->finish(GateState::eStopped); }
public:
    using operation_state_concept = protocols::operation_state_t;
public:
    ~EventWaitOperation() noexcept = default;
    EventWaitOperation() = delete;
    EventWaitOperation(Signal & signal, Receiver receiver) noexcept(std::is_nothrow_move_constructible_v<Receiver>) :
        m_signal_p(std::addressof(signal)),
        m_receiver(std::move(receiver)),
        m_node {AnyExecutableRef {this, &on_execute, &on_cancel}} {}
    EventWaitOperation(const EventWaitOperation &) = delete;
    EventWaitOperation(EventWaitOperation &&) = delete;
    EventWaitOperation & operator=(const EventWaitOperation &) = delete;
    EventWaitOperation & operator=(EventWaitOperation &&) = delete;
public:
    void start() & noexcept
    {
        const auto stop_token = exec::get_stop_token(exec::get_env(m_receiver));
        if (stop_token.stop_requested()) {
            exec::set_stopped(std::move(m_receiver));
            return;
        }
        switch (m_signal_p->enqueueWaiter(m_node)) {
            case EventEnqueueOutcome::eReady: { exec::set_value(std::move(m_receiver)); }  return;
            case EventEnqueueOutcome::eClosed: { exec::set_stopped(std::move(m_receiver)); } return; 
            case EventEnqueueOutcome::eBusy: { exec::set_error(std::move(m_receiver), std::make_error_code(std::errc::operation_in_progress)); } return; 
            case EventEnqueueOutcome::eWaiting: break;
        }
        m_stop_box.activate(stop_token, this);
        if (const auto previous = m_state.exchange(GateState::eArmed, std::memory_order_acq_rel);
            previous != GateState::eArming) {
            this->complete(previous);
        }
    }
private:
    void onStop() noexcept
    {
        if (m_signal_p->cancelWaiter(m_node)) {
            this->finish(GateState::eStopped);
        }
    }
    void finish(GateState kind) noexcept
    {
        if (m_state.exchange(kind, std::memory_order_acq_rel) == GateState::eArmed) {
            this->complete(kind);
        }
    }
    void complete(GateState kind) noexcept
    {
        m_stop_box.reset();
        if (kind == GateState::eValue) { exec::set_value(std::move(m_receiver)); }
        else { exec::set_stopped(std::move(m_receiver)); }
    }
private:
    Signal * m_signal_p;
    Receiver m_receiver;
    EventWaitNode m_node;
    std::atomic<GateState> m_state {GateState::eArming};
    LCF_ASYNC_NO_UNIQUE_ADDRESS StopBox m_stop_box {};
};

} // namespace lcf::async::details
