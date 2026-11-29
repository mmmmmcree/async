#pragma once

#include <async/config/macros.h>
#include <async/execution/operations.h>
#include <async/runtime/operation/details/OperationReceiver.h>

#include <memory>
#include <memory_resource>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <typename Scope, typename Sender, typename Receiver, typename Callback>
class ConnectedOperation final : private OperationCompletion
{
    using AdaptedReceiver = OperationReceiver<std::remove_cvref_t<Receiver>>;
public:
    ~ConnectedOperation() noexcept = default;
    ConnectedOperation() = delete;
    ConnectedOperation(Scope & scope, std::pmr::memory_resource & operation_resource,
        Sender && sender, Receiver && receiver, Callback && on_complete) :
        OperationCompletion {&finish},
        m_scope_p(std::addressof(scope)),
        m_operation_resource_p(std::addressof(operation_resource)),
        m_on_complete(std::forward<Callback>(on_complete)),
        m_state(exec::connect(std::forward<Sender>(sender), AdaptedReceiver {this, std::forward<Receiver>(receiver)})) {}
    ConnectedOperation(const ConnectedOperation &) = delete;
    ConnectedOperation(ConnectedOperation &&) = delete;
    ConnectedOperation & operator=(const ConnectedOperation &) = delete;
    ConnectedOperation & operator=(ConnectedOperation &&) = delete;
public:
    void start() noexcept { exec::start(m_state); }
    void discard() noexcept
    {
        auto * const scope_p = m_scope_p;
        std::pmr::polymorphic_allocator<> {m_operation_resource_p}.delete_object(this);
        scope_p->complete();
    }
private:
    static void finish(OperationCompletion & completion) noexcept
    {
        auto & operation = static_cast<ConnectedOperation &>(completion);
        auto * const scope_p = operation.m_scope_p;
        // Reclaim operation state before on_complete(), and decrement count after on_complete() returns.
        {
            auto on_complete = std::move(operation.m_on_complete);
            std::pmr::polymorphic_allocator<> {operation.m_operation_resource_p}.delete_object(&operation);
            on_complete();
        }
        scope_p->complete();
    }
private:
    Scope * m_scope_p;
    std::pmr::memory_resource * m_operation_resource_p;
    LCF_ASYNC_NO_UNIQUE_ADDRESS std::decay_t<Callback> m_on_complete;
    exec::connect_result_t<Sender, AdaptedReceiver> m_state;
};

} // namespace lcf::async::details
