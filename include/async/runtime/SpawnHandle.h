#pragma once

#include <async/config/macros.h>
#include <async/protocol.h>
#include <async/runtime/details/ManagedOperationRuntime.h>

#include <tuple>

LCF_ASYNC_EXPORT
namespace lcf::async {

class SpawnHandle
{
    struct NoopCompletion { void operator()() const noexcept {} };
    template <typename Callback>
    static constexpr bool k_valid_callback = std::constructible_from<std::decay_t<Callback>, Callback>
        and std::is_nothrow_move_constructible_v<std::decay_t<Callback>>
        and std::is_nothrow_invocable_v<std::decay_t<Callback> &>;
public:
    ~SpawnHandle() noexcept = default;
    SpawnHandle() noexcept = default;
    explicit SpawnHandle(details::ManagedOperationRuntime & operation_runtime) noexcept :
        m_managed_operation_runtime_p(std::addressof(operation_runtime)) {}
    SpawnHandle(const SpawnHandle &) noexcept = default;
    SpawnHandle(SpawnHandle &&) noexcept = default;
    SpawnHandle & operator=(const SpawnHandle &) noexcept = default;
    SpawnHandle & operator=(SpawnHandle &&) noexcept = default;
public:
    explicit operator bool() const noexcept { return m_managed_operation_runtime_p != nullptr; }
    // The context must outlive the prepared operation. Start or discard it
    // before blocking on drain. A factory returns a sender/receiver pair.
    template <typename Factory, typename Callback = NoopCompletion>
    requires std::invocable<Factory> and k_valid_callback<Callback>
    [[nodiscard]] std::expected<PreparedOperation, std::error_code> spawn(Factory && factory, Callback && on_complete = {}) const noexcept
    {
        if (not m_managed_operation_runtime_p) { return std::unexpected(std::make_error_code(std::errc::operation_not_permitted)); }
        return m_managed_operation_runtime_p->spawn(std::forward<Factory>(factory), std::forward<Callback>(on_complete));
    }
    template <sender_c Sender, receiver_c Receiver, typename Callback = NoopCompletion>
    requires k_valid_callback<Callback>
        and protocols::sender_to<Sender, details::OperationReceiver<std::remove_cvref_t<Receiver>>>
    [[nodiscard]] std::expected<PreparedOperation, std::error_code>
    spawn(Sender && sender, Receiver && receiver, Callback && on_complete = {}) const noexcept
    {
        return this->spawn([&]() noexcept { return std::forward_as_tuple(std::forward<Sender>(sender), std::forward<Receiver>(receiver)); },
            std::forward<Callback>(on_complete));
    }
private:
    details::ManagedOperationRuntime * m_managed_operation_runtime_p = nullptr;
};

} // namespace lcf::async
