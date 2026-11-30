#pragma once

#include <async/config/macros.h>
#include <async/execution/queries.h>
#include <async/execution/scope.h>
#include <async/protocol.h>
#include <async/runtime/details/ContextSignal.h>
#include <async/runtime/details/OperationCoordinator.h>

#include <memory>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

class RuntimeScopeToken;

class RuntimeScopeAssociation
{
    friend class RuntimeScopeToken;
    using Coordinator = details::OperationCoordinator<details::ContextSignal>;
public:
    ~RuntimeScopeAssociation() noexcept
    {
        if (m_coordinator_p) { m_coordinator_p->complete(); }
    }
    RuntimeScopeAssociation() noexcept = default;
    RuntimeScopeAssociation(const RuntimeScopeAssociation &) = delete;
    RuntimeScopeAssociation(RuntimeScopeAssociation && other) noexcept :
        m_coordinator_p(std::exchange(other.m_coordinator_p, nullptr)) {}
    RuntimeScopeAssociation & operator=(const RuntimeScopeAssociation &) = delete;
    RuntimeScopeAssociation & operator=(RuntimeScopeAssociation && other) noexcept
    {
        if (this == std::addressof(other)) { return *this; }
        if (m_coordinator_p) { m_coordinator_p->complete(); }
        m_coordinator_p = std::exchange(other.m_coordinator_p, nullptr);
        return *this;
    }
public:
    explicit operator bool() const noexcept { return m_coordinator_p != nullptr; }
    RuntimeScopeAssociation try_associate() const noexcept
    {
        if (m_coordinator_p and m_coordinator_p->tryAcquireActivity()) {
            return RuntimeScopeAssociation {m_coordinator_p};
        }
        return {};
    }
private:
    explicit RuntimeScopeAssociation(Coordinator * coordinator_p) noexcept :
        m_coordinator_p(coordinator_p) {}
private:
    Coordinator * m_coordinator_p = nullptr;
};

class RuntimeScopeToken
{
    using Coordinator = details::OperationCoordinator<details::ContextSignal>;
public:
    ~RuntimeScopeToken() noexcept = default;
    RuntimeScopeToken() = delete;
    RuntimeScopeToken(Coordinator & coordinator, exec::inplace_stop_token stop_token) noexcept :
        m_coordinator_p(std::addressof(coordinator)), m_stop_token(stop_token) {}
    RuntimeScopeToken(const RuntimeScopeToken &) noexcept = default;
    RuntimeScopeToken(RuntimeScopeToken &&) noexcept = default;
    RuntimeScopeToken & operator=(const RuntimeScopeToken &) noexcept = default;
    RuntimeScopeToken & operator=(RuntimeScopeToken &&) noexcept = default;
public:
    RuntimeScopeAssociation try_associate() const noexcept
    {
        if (m_coordinator_p->tryAcquireActivity()) {
            return RuntimeScopeAssociation {m_coordinator_p};
        }
        return {};
    }
    template <sender_c Sender>
    auto wrap(Sender && sender) const
    {
        return exec::write_env(
            std::forward<Sender>(sender),
            exec::prop {exec::get_stop_token, m_stop_token});
    }
private:
    Coordinator * m_coordinator_p;
    exec::inplace_stop_token m_stop_token;
};

static_assert(exec::scope_association<RuntimeScopeAssociation>);
static_assert(exec::scope_token<RuntimeScopeToken>);

} // namespace lcf::async
