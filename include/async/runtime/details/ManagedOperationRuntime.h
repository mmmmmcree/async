#pragma once

#include <async/core/error.h>
#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/protocols/receiver.h>
#include <async/runtime/PreparedOperation.h>
#include <async/runtime/details/ContextSignal.h>

#include <cassert>
#include <concepts>
#include <cstddef>
#include <expected>
#include <functional>
#include <memory_resource>
#include <mutex>
#include <new>
#include <system_error>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

class ManagedOperationRuntime
{
    template <typename, typename, typename> friend class ConnectedOperation;
public:
    ~ManagedOperationRuntime() noexcept { assert(m_outstanding_operation_count == 0); }
    explicit ManagedOperationRuntime(ContextSignal & context_signal) noexcept : m_context_signal(context_signal) {}
    ManagedOperationRuntime(const ManagedOperationRuntime &) = delete;
    ManagedOperationRuntime & operator=(const ManagedOperationRuntime &) = delete;
public:
    void configure(std::pmr::memory_resource & operation_resource) noexcept
    {
        const std::lock_guard lock {m_mutex};
        m_operation_resource_p = &operation_resource;
    }
    void close() noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (not m_admission_closed) {
            m_admission_closed = true;
            m_context_signal.notifyAll();
        }
    }
    bool isEmpty() const noexcept
    {
        const std::lock_guard lock {m_mutex};
        return m_outstanding_operation_count == 0;
    }
    bool isClosedAndEmpty() const noexcept
    {
        const std::lock_guard lock {m_mutex};
        return m_admission_closed and m_outstanding_operation_count == 0;
    }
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
        if (--m_outstanding_operation_count == 0 and m_admission_closed) { m_context_signal.notifyAll(); }
    }
private:
    ContextSignal & m_context_signal;
    mutable std::mutex m_mutex;
    std::pmr::memory_resource * m_operation_resource_p = nullptr;
    std::size_t m_outstanding_operation_count = 0;
    bool m_admission_closed = false;
};

struct OperationCompletion
{
    void finish() noexcept { m_finish(*this); }

    void (*m_finish)(OperationCompletion &) noexcept;
};

template <typename Receiver>
struct OperationReceiver
{
    using receiver_concept = protocols::receiver_t;

    decltype(auto) get_env() const noexcept { return exec::get_env(m_receiver); }

    template <typename... Values>
    requires std::invocable<exec::set_value_t, Receiver &&, Values...>
    void set_value(Values &&... values) && noexcept
    { this->complete(exec::set_value, std::forward<Values>(values)...); }

    template <typename Error>
    requires std::invocable<exec::set_error_t, Receiver &&, Error>
    void set_error(Error && error) && noexcept
    { this->complete(exec::set_error, std::forward<Error>(error)); }

    void set_stopped() && noexcept requires std::invocable<exec::set_stopped_t, Receiver &&>
    { this->complete(exec::set_stopped); }

    OperationCompletion * m_completion_p;
    Receiver m_receiver;

private:
    template <typename Completion, typename... Args>
    void complete(Completion completion, Args &&... args) noexcept
    {
        auto * operation_completion_p = m_completion_p;
        completion(std::move(m_receiver), std::forward<Args>(args)...);
        operation_completion_p->finish();
    }
};

template <typename Sender, typename Receiver, typename Callback>
class ConnectedOperation final : private OperationCompletion
{
public:
    ConnectedOperation(ManagedOperationRuntime & operation_runtime, std::pmr::memory_resource & operation_resource,
        Sender && sender, Receiver && receiver, Callback && on_complete) :
        OperationCompletion {&finish}, m_operation_runtime(operation_runtime), m_operation_resource(operation_resource),
        m_on_complete(std::forward<Callback>(on_complete)),
        m_state(exec::connect(std::forward<Sender>(sender),
            OperationReceiver<std::remove_cvref_t<Receiver>> {this, std::forward<Receiver>(receiver)})) {}
public:
    void start() noexcept { exec::start(m_state); }
    void discard() noexcept
    {
        auto & operation_runtime = m_operation_runtime;
        std::pmr::polymorphic_allocator<> {&m_operation_resource}.delete_object(this);
        operation_runtime.complete();
    }
private:
    static void finish(OperationCompletion & completion) noexcept
    {
        auto & operation = static_cast<ConnectedOperation &>(completion);
        auto & operation_runtime = operation.m_operation_runtime;
        {
            auto on_complete = std::move(operation.m_on_complete);
            std::pmr::polymorphic_allocator<> {&operation.m_operation_resource}.delete_object(&operation);
            on_complete();
        }
        operation_runtime.complete();
    }
private:
    ManagedOperationRuntime & m_operation_runtime;
    std::pmr::memory_resource & m_operation_resource;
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
    try {
        auto [sender, receiver] = std::invoke(std::forward<Factory>(factory));
        using Operation = ConnectedOperation<decltype(sender), decltype(receiver), Callback>;
        auto * operation_p = std::pmr::polymorphic_allocator<> {operation_resource_p}.template new_object<Operation>(
            *this, *operation_resource_p, std::forward<decltype(sender)>(sender), std::forward<decltype(receiver)>(receiver),
            std::forward<Callback>(on_complete));
        return PreparedOperation {operation_p,
            [](void * state_p) noexcept { static_cast<Operation *>(state_p)->start(); },
            [](void * state_p) noexcept { static_cast<Operation *>(state_p)->discard(); }};
    } catch (const std::bad_alloc &) {
        ec = std::make_error_code(std::errc::not_enough_memory);
    } catch (const std::system_error & error) {
        ec = error.code();
        if (not ec) { ec = errc::unexpected_exception; }
    } catch (...) {
        ec = errc::unexpected_exception;
    }
    this->complete();
    return std::unexpected(ec);
}

} // namespace lcf::async::details
