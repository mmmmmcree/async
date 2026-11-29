#pragma once

#include <async/config/macros.h>
#include <async/protocol.h>
#include <async/runtime/operation/declarations/concepts.h>
#include <async/runtime/operation/details/OperationScope.h>

#include <concepts>
#include <expected>
#include <memory>
#include <system_error>
#include <tuple>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

class OperationSpawnHandle
{
    struct NoopCompletion { void operator()() const noexcept {} };
public:
    ~OperationSpawnHandle() noexcept = default;
    OperationSpawnHandle() noexcept = default;
    explicit OperationSpawnHandle(details::OperationScope & operation_scope) noexcept :
        m_operation_scope_p(std::addressof(operation_scope)) {}
    OperationSpawnHandle(const OperationSpawnHandle &) noexcept = default;
    OperationSpawnHandle(OperationSpawnHandle &&) noexcept = default;
    OperationSpawnHandle & operator=(const OperationSpawnHandle &) noexcept = default;
    OperationSpawnHandle & operator=(OperationSpawnHandle &&) noexcept = default;
public:
    explicit operator bool() const noexcept { return m_operation_scope_p != nullptr; }
    // The context must outlive the prepared operation. Start or discard it
    // before blocking on drain. A factory returns a sender/receiver pair.
    template <operation_factory_c Factory, operation_completion_callback_c Callback = NoopCompletion>
    [[nodiscard]] std::expected<PreparedOperation, std::error_code> spawn(Factory && factory, Callback && on_complete = {}) const noexcept
    {
        if (not m_operation_scope_p) { return std::unexpected(std::make_error_code(std::errc::operation_not_permitted)); }
        return m_operation_scope_p->spawn(std::forward<Factory>(factory), std::forward<Callback>(on_complete));
    }
    template <sender_c Sender, receiver_c Receiver, operation_completion_callback_c Callback = NoopCompletion>
    requires protocols::sender_to<Sender, details::OperationReceiver<std::remove_cvref_t<Receiver>>>
    [[nodiscard]] std::expected<PreparedOperation, std::error_code>
    spawn(Sender && sender, Receiver && receiver, Callback && on_complete = {}) const noexcept
    {
        return this->spawn([&]() noexcept { return std::forward_as_tuple(std::forward<Sender>(sender), std::forward<Receiver>(receiver)); },
            std::forward<Callback>(on_complete));
    }
    template <typename FactoryRef, typename... Args>
    requires requires(const FactoryRef & factory, OperationSpawnHandle self, Args &&... args) {
        { factory.spawn(self, std::forward<Args>(args)...) } noexcept -> std::same_as<std::expected<PreparedOperation, std::error_code>>;
    }
    [[nodiscard]] std::expected<PreparedOperation, std::error_code>
    spawn(const FactoryRef & factory, Args &&... args) const noexcept
    { return factory.spawn(*this, std::forward<Args>(args)...); }
private:
    details::OperationScope * m_operation_scope_p = nullptr;
};

} // namespace lcf::async
