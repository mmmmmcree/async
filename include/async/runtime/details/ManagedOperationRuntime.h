#pragma once

#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/protocols/receiver.h>
#include <async/runtime/PreparedOperation.h>
#include <async/runtime/details/ContextSignal.h>
#include <async/runtime/details/error_handling.h>

#include <cassert>
#include <functional>
#include <memory_resource>
#include <mutex>

namespace lcf::async::details {

class ManagedOperationRuntime
{
    template <typename, typename, typename> friend class ConnectedOperation;
public:
    ~ManagedOperationRuntime() noexcept { assert(m_outstanding_operation_count == 0); }
    ManagedOperationRuntime() = delete;
    explicit ManagedOperationRuntime(ContextSignal & context_signal) noexcept : m_context_signal_p(std::addressof(context_signal)) {}
    ManagedOperationRuntime(const ManagedOperationRuntime &) = delete;
    ManagedOperationRuntime(ManagedOperationRuntime &&) = delete;
    ManagedOperationRuntime & operator=(const ManagedOperationRuntime &) = delete;
    ManagedOperationRuntime & operator=(ManagedOperationRuntime &&) = delete;
public:
    void configure(std::pmr::memory_resource & operation_resource) noexcept
    {
        const std::lock_guard lock {m_mutex};
        m_operation_resource_p = std::addressof(operation_resource);
    }
    void close() noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (not m_admission_closed) {
            m_admission_closed = true;
            m_context_signal_p->notifyAll();
        }
    }
    bool isEmpty() const noexcept { const std::lock_guard lock {m_mutex}; return m_outstanding_operation_count == 0; }
    bool isClosedAndEmpty() const noexcept
    { const std::lock_guard lock {m_mutex}; return m_admission_closed and m_outstanding_operation_count == 0; }
    template <typename Factory, typename Callback>
    std::expected<PreparedOperation, std::error_code> spawn(Factory && factory, Callback && on_complete) noexcept;
private:
    std::pmr::memory_resource * tryReserveOperation(std::error_code & ec) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_admission_closed) { ec = std::make_error_code(std::errc::operation_canceled); }
        else if (not m_operation_resource_p) { ec = std::make_error_code(std::errc::operation_not_permitted); }
        else { ++m_outstanding_operation_count; return m_operation_resource_p; }
        return nullptr;
    }
    void complete() noexcept
    {
        const std::lock_guard lock {m_mutex};
        assert(m_outstanding_operation_count > 0);
        if (--m_outstanding_operation_count == 0 and m_admission_closed) { m_context_signal_p->notifyAll(); }
    }
private:
    ContextSignal * m_context_signal_p;
    mutable std::mutex m_mutex;
    std::pmr::memory_resource * m_operation_resource_p = nullptr;
    std::size_t m_outstanding_operation_count = 0;
    bool m_admission_closed = false;
};

struct OperationCompletion
{
    void finish() noexcept { m_finish_f(*this); }

    void (*m_finish_f)(OperationCompletion &) noexcept = nullptr;
};

template <typename Receiver>
struct OperationReceiver
{
    using receiver_concept = protocols::receiver_t;

    decltype(auto) get_env() const noexcept { return exec::get_env(m_receiver); }

    template <typename... Values>
    requires std::invocable<exec::set_value_t, Receiver &&, Values...>
    void set_value(Values &&... values) && noexcept { this->complete(exec::set_value, std::forward<Values>(values)...); }

    template <typename Error>
    requires std::invocable<exec::set_error_t, Receiver &&, Error>
    void set_error(Error && error) && noexcept { this->complete(exec::set_error, std::forward<Error>(error)); }

    void set_stopped() && noexcept requires std::invocable<exec::set_stopped_t, Receiver &&>
    { this->complete(exec::set_stopped); }

    OperationCompletion * m_completion_p;
    Receiver m_receiver;

private:
    template <typename Completion, typename... Arguments>
    void complete(Completion completion, Arguments &&... arguments) noexcept
    {
        auto * const operation_completion_p = m_completion_p;
        completion(std::move(m_receiver), std::forward<Arguments>(arguments)...);
        operation_completion_p->finish();
    }
};

template <typename Sender, typename Receiver, typename Callback>
class ConnectedOperation final : private OperationCompletion
{
public:
    ~ConnectedOperation() noexcept = default;
    ConnectedOperation() = delete;
    ConnectedOperation(ManagedOperationRuntime & operation_runtime, std::pmr::memory_resource & operation_resource,
        Sender && sender, Receiver && receiver, Callback && on_complete) :
        OperationCompletion {&finish},
        m_operation_runtime_p(std::addressof(operation_runtime)),
        m_operation_resource_p(std::addressof(operation_resource)),
        m_on_complete(std::forward<Callback>(on_complete)),
        m_state(exec::connect(std::forward<Sender>(sender),
            OperationReceiver<std::remove_cvref_t<Receiver>> {this, std::forward<Receiver>(receiver)})) {}
    ConnectedOperation(const ConnectedOperation &) = delete;
    ConnectedOperation(ConnectedOperation &&) = delete;
    ConnectedOperation & operator=(const ConnectedOperation &) = delete;
    ConnectedOperation & operator=(ConnectedOperation &&) = delete;
public:
    void start() noexcept { exec::start(m_state); }
    void discard() noexcept
    {
        auto * const operation_runtime_p = m_operation_runtime_p;
        std::pmr::polymorphic_allocator<> {m_operation_resource_p}.delete_object(this);
        operation_runtime_p->complete();
    }
private:
    static void finish(OperationCompletion & completion) noexcept
    {
        auto & operation = static_cast<ConnectedOperation &>(completion);
        auto * const operation_runtime_p = operation.m_operation_runtime_p;
        // Reclaim operation state before on_complete(), and decrement count after on_complete() returns.
        {
            auto on_complete = std::move(operation.m_on_complete);
            std::pmr::polymorphic_allocator<> {operation.m_operation_resource_p}.delete_object(&operation);
            on_complete();
        }
        operation_runtime_p->complete();
    }
private:
    ManagedOperationRuntime * m_operation_runtime_p;
    std::pmr::memory_resource * m_operation_resource_p;
#if __has_cpp_attribute(msvc::no_unique_address)
    [[msvc::no_unique_address]]
#elif __has_cpp_attribute(no_unique_address)
    [[no_unique_address]]
#endif
    std::decay_t<Callback> m_on_complete;
    exec::connect_result_t<Sender, OperationReceiver<std::remove_cvref_t<Receiver>>> m_state;
};

template <typename Factory, typename Callback>
std::expected<PreparedOperation, std::error_code> ManagedOperationRuntime::spawn(Factory && factory, Callback && on_complete) noexcept
{
    std::error_code ec;
    auto * operation_resource_p = this->tryReserveOperation(ec);
    if (not operation_resource_p) { return std::unexpected(ec); }
    auto result = try_to_expected([&] {
        auto [sender, receiver] = std::invoke(std::forward<Factory>(factory));
        using Operation = ConnectedOperation<decltype(sender), decltype(receiver), Callback>;
        auto * operation_p = std::pmr::polymorphic_allocator<> {operation_resource_p}.template new_object<Operation>(
            *this, *operation_resource_p, std::forward<decltype(sender)>(sender), std::forward<decltype(receiver)>(receiver),
            std::forward<Callback>(on_complete));
        return PreparedOperation {operation_p,
            [](void * state_p) noexcept { static_cast<Operation *>(state_p)->start(); },
            [](void * state_p) noexcept { static_cast<Operation *>(state_p)->discard(); }};
    });
    if (not result) { this->complete(); }
    return result;
}

} // namespace lcf::async::details
