#pragma once

#include <async/config/macros.h>
#include <async/core/error.h>
#include <async/core/notify/declarations/concepts.h>
#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/protocols/receiver.h>

#include <cassert>
#include <concepts>
#include <cstddef>
#include <memory_resource>
#include <mutex>
#include <new>
#include <system_error>
#include <type_traits>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

class SpawnHandle;

namespace details {

class OperationRuntime
{
    friend class ::lcf::async::SpawnHandle;
    template <typename, typename, typename> friend class ConnectedOperation;
public:
    template <notify::signal_c Signal>
    explicit OperationRuntime(Signal & signal) noexcept : m_signal_p(&signal),
        m_notify_f([](void * pointer) noexcept { static_cast<Signal *>(pointer)->notifyAll(); }) {}

    ~OperationRuntime() noexcept { assert(m_active == 0); }
    OperationRuntime(const OperationRuntime &) = delete;
    OperationRuntime & operator=(const OperationRuntime &) = delete;

    void configure(std::pmr::memory_resource & resource) noexcept
    {
        const std::lock_guard lock {m_mutex};
        m_resource_p = &resource;
    }

    void close() noexcept
    {
        const std::lock_guard lock {m_mutex};
        m_closed = true;
    }

    bool isEmpty() const noexcept
    {
        const std::lock_guard lock {m_mutex};
        return m_active == 0;
    }
private:
    std::pmr::memory_resource * tryStart(std::error_code & ec) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_closed) { ec = std::make_error_code(std::errc::operation_canceled); }
        else if (not m_resource_p) { ec = std::make_error_code(std::errc::operation_not_permitted); }
        else { ++m_active; return m_resource_p; }
        return nullptr;
    }

    void complete() noexcept
    {
        // Serialize the final wake with the driver's check for an empty runtime.
        const std::lock_guard lock {m_mutex};
        if (--m_active == 0 and m_closed) { m_notify_f(m_signal_p); }
    }

    void * m_signal_p;
    void (*m_notify_f)(void *) noexcept;
    mutable std::mutex m_mutex;
    std::pmr::memory_resource * m_resource_p = nullptr;
    std::size_t m_active = 0;
    bool m_closed = false;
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
        auto * operation = m_completion_p;
        completion(std::move(m_receiver), std::forward<Args>(args)...);
        operation->finish();
    }
};

struct NoopCompletion
{
    void operator()() const noexcept {}
};

template <typename Sender, typename Receiver, typename Callback>
class ConnectedOperation final : private OperationCompletion
{
public:
    ConnectedOperation(OperationRuntime & runtime, std::pmr::memory_resource & resource,
        Sender && sender, Receiver && receiver, Callback && on_complete) :
        OperationCompletion {&finish}, m_runtime(runtime), m_resource(resource),
        m_on_complete(std::forward<Callback>(on_complete)),
        m_state(exec::connect(std::forward<Sender>(sender),
            OperationReceiver<std::remove_cvref_t<Receiver>> {this, std::forward<Receiver>(receiver)})) {}

    void start() noexcept { exec::start(m_state); }

private:
    static void finish(OperationCompletion & completion) noexcept
    {
        auto & operation = static_cast<ConnectedOperation &>(completion);
        auto & runtime = operation.m_runtime;
        {
            auto on_complete = std::move(operation.m_on_complete);
            std::pmr::polymorphic_allocator<> {&operation.m_resource}.delete_object(&operation);
            on_complete();
        }
        runtime.complete();
    }

    OperationRuntime & m_runtime;
    std::pmr::memory_resource & m_resource;
#if __has_cpp_attribute(msvc::no_unique_address)
    [[msvc::no_unique_address]]
#elif __has_cpp_attribute(no_unique_address)
    [[no_unique_address]]
#endif
    std::decay_t<Callback> m_on_complete;
    exec::connect_result_t<Sender, OperationReceiver<std::remove_cvref_t<Receiver>>> m_state;
};

} // namespace details

class SpawnHandle
{
public:
    SpawnHandle() noexcept = default;
    explicit SpawnHandle(details::OperationRuntime & runtime) noexcept : m_runtime_p(&runtime) {}

    // The context must outlive the handle. A successfully spawned operation
    // invokes its optional callback once after state reclamation on the
    // completion thread, which can be the calling thread.
    template <typename Sender, protocols::receiver Receiver, typename Callback = details::NoopCompletion>
    requires std::is_nothrow_move_constructible_v<std::decay_t<Callback>>
        and std::is_nothrow_invocable_v<std::decay_t<Callback> &>
    [[nodiscard]] std::error_code spawn(Sender && sender, Receiver && receiver, Callback && on_complete = {}) const noexcept
    {
        using Operation = details::ConnectedOperation<Sender, Receiver, Callback>;
        if (not m_runtime_p) { return std::make_error_code(std::errc::operation_not_permitted); }
        auto & runtime = *m_runtime_p;
        std::error_code ec;
        auto * resource = runtime.tryStart(ec);
        if (not resource) { return ec; }

        Operation * operation;
        try {
            operation = std::pmr::polymorphic_allocator<> {resource}.template new_object<Operation>(
                runtime, *resource, std::forward<Sender>(sender), std::forward<Receiver>(receiver),
                std::forward<Callback>(on_complete));
        } catch (const std::bad_alloc &) {
            ec = std::make_error_code(std::errc::not_enough_memory);
        } catch (const std::system_error & error) {
            ec = error.code();
            if (not ec) { ec = errc::unexpected_exception; }
        } catch (...) {
            ec = errc::unexpected_exception;
        }
        if (ec) {
            runtime.complete();
            return ec;
        }
        // Synchronous completion may release the storage during start().
        operation->start();
        return {};
    }
private:
    details::OperationRuntime * m_runtime_p = nullptr;
};

} // namespace lcf::async
