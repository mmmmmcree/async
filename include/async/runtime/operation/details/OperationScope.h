#pragma once

#include <async/runtime/details/ActivityGate.h>
#include <async/runtime/details/ContextSignal.h>
#include <async/runtime/details/error_handling.h>
#include <async/runtime/operation/PreparedOperation.h>
#include <async/runtime/operation/details/ConnectedOperation.h>

#include <atomic>
#include <cassert>
#include <expected>
#include <functional>
#include <memory>
#include <memory_resource>
#include <system_error>
#include <utility>

namespace lcf::async::details {

class OperationScope
{
    template <typename, typename, typename, typename> friend class ConnectedOperation;
public:
    ~OperationScope() noexcept { assert(this->isEmpty()); }
    OperationScope() = delete;
    explicit OperationScope(ContextSignal & context_signal) noexcept : m_context_signal_p(std::addressof(context_signal)) {}
    OperationScope(const OperationScope &) = delete;
    OperationScope(OperationScope &&) = delete;
    OperationScope & operator=(const OperationScope &) = delete;
    OperationScope & operator=(OperationScope &&) = delete;
public:
    void configure(std::pmr::memory_resource & operation_resource) noexcept
    { m_operation_resource_p.store(std::addressof(operation_resource), std::memory_order_release); }
    void close() noexcept
    {
        if (m_gate.close()) { m_context_signal_p->notifyAll(); }
    }
    bool isEmpty() const noexcept { return m_gate.isEmpty(); }
    bool isClosedAndEmpty() const noexcept { return m_gate.isClosedAndQuiescent(); }
    template <typename Factory, typename Callback>
    std::expected<PreparedOperation, std::error_code> spawn(Factory && factory, Callback && on_complete) noexcept
    {
        std::error_code ec;
        auto * const operation_resource_p = this->tryReserve(ec);
        if (not operation_resource_p) { return std::unexpected(ec); }
        auto result = try_to_expected([&] {
            auto [sender, receiver] = std::invoke(std::forward<Factory>(factory));
            using Operation = ConnectedOperation<OperationScope, decltype(sender), decltype(receiver), Callback>;
            auto * const operation_p = std::pmr::polymorphic_allocator<> {operation_resource_p}.template new_object<Operation>(
                *this, *operation_resource_p, std::forward<decltype(sender)>(sender), std::forward<decltype(receiver)>(receiver),
                std::forward<Callback>(on_complete));
            return PreparedOperation {operation_p,
                [](void * state_p) noexcept { static_cast<Operation *>(state_p)->start(); },
                [](void * state_p) noexcept { static_cast<Operation *>(state_p)->discard(); }};
        });
        if (not result) { this->complete(); }
        return result;
    }
private:
    std::pmr::memory_resource * tryReserve(std::error_code & ec) noexcept
    {
        if (m_gate.isClosed()) {
            ec = std::make_error_code(std::errc::operation_canceled);
            return nullptr;
        }
        auto * const resource_p = m_operation_resource_p.load(std::memory_order_acquire);
        if (not resource_p) {
            ec = std::make_error_code(std::errc::operation_not_permitted);
            return nullptr;
        }
        if (not m_gate.tryEnter()) {
            ec = std::make_error_code(std::errc::operation_canceled);
            return nullptr;
        }
        return resource_p;
    }
    void complete() noexcept
    {
        if (m_gate.leave()) { m_context_signal_p->notifyAll(); }
    }
private:
    ContextSignal * m_context_signal_p;
    std::atomic<std::pmr::memory_resource *> m_operation_resource_p {nullptr};
    ActivityGate m_gate;
};

} // namespace lcf::async::details
