#pragma once

#include <async/config/macros.h>
#include <async/runtime/handle/OperationSpawnHandle.h>
#include <async/runtime/operation/declarations/concepts.h>
#include <async/runtime/operation/details/InlineCompletionCallback.h>

#include <concepts>
#include <expected>
#include <functional>
#include <memory>
#include <system_error>
#include <type_traits>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

// Non-owning type-erased reference to an operation factory returning a sender/receiver pair.
template <typename... Args>
class AnyOperationFactoryRef
{
    using SpawnFunction = std::expected<PreparedOperation, std::error_code> (*)(
        void *, OperationSpawnHandle, details::InlineCompletionCallback, Args...) noexcept;
public:
    ~AnyOperationFactoryRef() noexcept = default;
    AnyOperationFactoryRef() = delete;
    template <typename Factory>
    requires (not std::same_as<std::remove_cv_t<Factory>, AnyOperationFactoryRef>)
        and operation_factory_c<Factory &, Args...>
    explicit AnyOperationFactoryRef(Factory & factory) noexcept :
        m_factory_p(const_cast<void *>(static_cast<const void *>(std::addressof(factory)))),
        m_spawn_f([](void * factory_p, OperationSpawnHandle spawn_handle,
            details::InlineCompletionCallback on_complete, Args... args) noexcept {
            auto & typed_factory = *static_cast<Factory *>(factory_p);
            return spawn_handle.spawn(
                [&] { return std::invoke(typed_factory, std::forward<Args>(args)...); },
                std::move(on_complete));
        }) {}
    template <typename Factory>
    requires (not std::same_as<std::remove_cv_t<Factory>, AnyOperationFactoryRef>)
    explicit AnyOperationFactoryRef(const Factory &&) = delete;
    AnyOperationFactoryRef(const AnyOperationFactoryRef &) noexcept = default;
    AnyOperationFactoryRef(AnyOperationFactoryRef &&) noexcept = default;
    AnyOperationFactoryRef & operator=(const AnyOperationFactoryRef &) noexcept = default;
    AnyOperationFactoryRef & operator=(AnyOperationFactoryRef &&) noexcept = default;
public:
    [[nodiscard]] std::expected<PreparedOperation, std::error_code>
    spawn(OperationSpawnHandle spawn_handle, Args... args) const noexcept
    { return m_spawn_f(m_factory_p, spawn_handle, {}, std::forward<Args>(args)...); }
    template <typename Callback>
    requires details::InlineCompletionCallback::k_fits<Callback>
    [[nodiscard]] std::expected<PreparedOperation, std::error_code>
    spawn(OperationSpawnHandle spawn_handle, Args... args, Callback && on_complete) const noexcept
    {
        return m_spawn_f(m_factory_p, spawn_handle,
            details::InlineCompletionCallback {std::forward<Callback>(on_complete)},
            std::forward<Args>(args)...);
    }
private:
    void * m_factory_p;
    SpawnFunction m_spawn_f;
};

} // namespace lcf::async
