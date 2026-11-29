#pragma once

#include <async/config/macros.h>
#include <async/execution/operations.h>

#include <memory>

namespace lcf::async::details {

class ManagedOperationRuntime;

} // namespace lcf::async::details

LCF_ASYNC_EXPORT
namespace lcf::async {

class PreparedOperation
{
    friend class details::ManagedOperationRuntime;
    using OperationFunction = void (*)(void *) noexcept;
public:
    using consuming_operation_concept = exec::details::consuming_operation_t;
public:
    ~PreparedOperation() noexcept = default;
    PreparedOperation() = delete;
    PreparedOperation(const PreparedOperation &) = delete;
    PreparedOperation(PreparedOperation &&) noexcept = default;
    PreparedOperation & operator=(const PreparedOperation &) = delete;
    PreparedOperation & operator=(PreparedOperation &&) noexcept = default;
private:
    PreparedOperation(void * state_p, OperationFunction start_f, OperationFunction discard_f) noexcept :
        m_state(state_p, discard_f), m_start_f(start_f) {}
public:
    explicit operator bool() const noexcept { return static_cast<bool>(m_state); }
    void start() && noexcept
    {
        if (auto * state_p = m_state.release()) { m_start_f(state_p); }
    }
private:
    std::unique_ptr<void, OperationFunction> m_state;
    OperationFunction m_start_f;
};

} // namespace lcf::async
