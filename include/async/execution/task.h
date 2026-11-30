#pragma once

#include <async/config/macros.h>
#include <async/execution/ext/details/TaskFrameAllocator.h>
#include <async/execution/ext/details/TaskSchedulerRef.h>
#include <async/execution/ext/details/TaskSenderAwaiter.h>
#include <async/execution/ext/with_stopped.h>
#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/protocol.h>

#include <concepts>
#include <coroutine>
#include <exception>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

namespace lcf::async::exec::ext::details {

template <typename Value>
struct TaskValueSignature { using type = exec::set_value_t(Value); };
template <>
struct TaskValueSignature<void> { using type = exec::set_value_t(); };

template <typename Value>
struct TaskResultStorage
{
    std::optional<Value> m_value {};
    template <typename Arg = Value>
    void return_value(Arg && value) { m_value.emplace(std::forward<Arg>(value)); }
};

template <>
struct TaskResultStorage<void>
{
    void return_void() noexcept {}
};

} // namespace lcf::async::exec::ext::details

LCF_ASYNC_EXPORT
namespace lcf::async::exec {

template <typename Error>
struct with_error
{
    using type = std::decay_t<Error>;
    type m_error;
};

template <typename Error>
with_error(Error) -> with_error<Error>;

template <typename Value = void>
class [[nodiscard]] task
{
    static_assert(std::is_void_v<Value> or std::move_constructible<Value>,
        "task<Value> requires Value to be void or move-constructible");

    template <typename>
    friend class task;

    struct Attrs
    {
        template <typename Env>
        requires requires(const Env & env) { exec::get_start_scheduler(env); }
        auto query(exec::get_completion_scheduler_t<exec::set_value_t>, const Env & env) const noexcept
        { return exec::get_start_scheduler(env); }
    };

    using ValueSignature = typename ext::details::TaskValueSignature<Value>::type;
public:
    class promise_type : public ext::details::FrameAllocatorBase, public ext::details::TaskResultStorage<Value>
    {
        template <typename>
        friend class task;

        struct FinalAwaiter
        {
            bool await_ready() const noexcept { return false; }
            std::coroutine_handle<> await_suspend(std::coroutine_handle<promise_type> coro) const noexcept
            {
                auto & promise = coro.promise();
                const auto continuation = promise.m_continuation;
                auto * const fn = promise.m_stopped ? continuation.m_on_stopped_f : continuation.m_on_done_f;
                return fn ? fn(continuation.m_state_p) : std::noop_coroutine();
            }
            void await_resume() const noexcept {}
        };

        template <typename ChildValue>
        class ChildTaskAwaiter
        {
            using ChildPromise = typename task<ChildValue>::promise_type;
            static std::coroutine_handle<> on_done(void * p) noexcept { return static_cast<ChildTaskAwaiter *>(p)->m_parent_coro; }
            static std::coroutine_handle<> on_stopped(void * p) noexcept
            {
                auto * const self_p = static_cast<ChildTaskAwaiter *>(p);
                if (auto child = std::exchange(self_p->m_child_coro, {})) { child.destroy(); }
                return self_p->m_parent_coro.promise().unhandled_stopped();
            }
        public:
            ~ChildTaskAwaiter() noexcept { if (m_child_coro) { m_child_coro.destroy(); } }
            explicit ChildTaskAwaiter(std::coroutine_handle<ChildPromise> child) noexcept : m_child_coro(child) {}
            ChildTaskAwaiter(const ChildTaskAwaiter &) = delete;
            ChildTaskAwaiter(ChildTaskAwaiter && other) noexcept :
                m_child_coro(std::exchange(other.m_child_coro, {})), m_parent_coro(other.m_parent_coro) {}
            ChildTaskAwaiter & operator=(const ChildTaskAwaiter &) = delete;
            ChildTaskAwaiter & operator=(ChildTaskAwaiter &&) = delete;

            bool await_ready() const noexcept { return false; }
            std::coroutine_handle<> await_suspend(std::coroutine_handle<promise_type> parent) noexcept
            {
                m_parent_coro = parent;
                auto & child_promise = m_child_coro.promise();
                child_promise.m_context_p = parent.promise().m_context_p;
                child_promise.m_continuation = {this, &on_done, &on_stopped};
                return m_child_coro;
            }
            ChildValue await_resume()
            {
                auto child = std::exchange(m_child_coro, {});
                auto & child_promise = child.promise();
                if (child_promise.m_exception) {
                    auto exception = std::move(child_promise.m_exception);
                    child.destroy();
                    std::rethrow_exception(std::move(exception));
                }
                if constexpr (std::is_void_v<ChildValue>) { child.destroy(); }
                else { ChildValue value = std::move(*child_promise.m_value); child.destroy(); return value; }
            }
        private:
            std::coroutine_handle<ChildPromise> m_child_coro;
            std::coroutine_handle<promise_type> m_parent_coro {};
        };
    public:
        task get_return_object() noexcept { return task {std::coroutine_handle<promise_type>::from_promise(*this)}; }
        std::suspend_always initial_suspend() const noexcept { return {}; }
        FinalAwaiter final_suspend() const noexcept { return {}; }
        void unhandled_exception() noexcept { m_exception = std::current_exception(); }
        std::coroutine_handle<> unhandled_stopped() noexcept
        {
            m_stopped = true;
            return m_continuation.m_on_stopped_f ? m_continuation.m_on_stopped_f(m_continuation.m_state_p)
                                                 : std::noop_coroutine();
        }
        ext::details::TaskPromiseEnv get_env() const noexcept { return ext::details::TaskPromiseEnv {m_context_p}; }

        FinalAwaiter yield_value(ext::with_stopped) noexcept { m_stopped = true; return {}; }
        template <typename Error>
        FinalAwaiter yield_value(with_error<Error> error) noexcept
        { m_exception = ext::details::to_exception_ptr(std::move(error.m_error)); return {}; }

        FinalAwaiter await_transform(ext::with_stopped) noexcept { m_stopped = true; return {}; }
        template <typename Error>
        FinalAwaiter await_transform(with_error<Error> error) noexcept
        { m_exception = ext::details::to_exception_ptr(std::move(error.m_error)); return {}; }

        template <typename ChildValue>
        ChildTaskAwaiter<ChildValue> await_transform(task<ChildValue> && child) noexcept
        { return ChildTaskAwaiter<ChildValue> {std::exchange(child.m_coro, {})}; }

        template <sender_c Sender>
        ext::details::SenderAwaiter<Sender, promise_type> await_transform(Sender && sender)
        { return ext::details::SenderAwaiter<Sender, promise_type> {std::forward<Sender>(sender), m_context_p}; }

        template <typename Awaitable>
        requires (not sender_c<Awaitable>)
        decltype(auto) await_transform(Awaitable && awaitable) const noexcept
        { return std::forward<Awaitable>(awaitable); }
    private:
        const ext::details::TaskContext * m_context_p = nullptr;
        ext::details::TaskContinuation m_continuation {};
        std::exception_ptr m_exception {};
        bool m_stopped = false;
    };

    template <typename Receiver>
    class OperationState
    {
        using OuterEnv = exec::env_of_t<Receiver>;
        using StartScheduler = decltype(ext::details::extract_start_scheduler(std::declval<const OuterEnv &>()));
        using OuterStopToken = std::remove_cvref_t<decltype(exec::get_stop_token(std::declval<const OuterEnv &>()))>;

        static std::coroutine_handle<> on_done(void * state_p) noexcept
        {
            auto & self = *static_cast<OperationState *>(state_p);
            self.m_stop_bridge.reset();
            auto coro = std::exchange(self.m_coro, {});
            auto exception = std::move(coro.promise().m_exception);
            if constexpr (std::is_void_v<Value>) {
                coro.destroy();
                if (exception) { exec::set_error(std::move(self.m_receiver), std::move(exception)); }
                else { exec::set_value(std::move(self.m_receiver)); }
            } else {
                std::optional<Value> value = exception ? std::nullopt : std::move(coro.promise().m_value);
                coro.destroy();
                if (exception) { exec::set_error(std::move(self.m_receiver), std::move(exception)); }
                else { exec::set_value(std::move(self.m_receiver), std::move(*value)); }
            }
            return std::noop_coroutine();
        }
        static std::coroutine_handle<> on_stopped(void * state_p) noexcept
        {
            auto & self = *static_cast<OperationState *>(state_p);
            self.m_stop_bridge.reset();
            if (auto coro = std::exchange(self.m_coro, {})) { coro.destroy(); }
            exec::set_stopped(std::move(self.m_receiver));
            return std::noop_coroutine();
        }
    public:
        using operation_state_concept = protocols::operation_state_t;
        ~OperationState() noexcept { if (m_coro) { m_coro.destroy(); } }
        OperationState() = delete;
        OperationState(std::coroutine_handle<promise_type> coro, Receiver receiver) noexcept(
            std::is_nothrow_move_constructible_v<Receiver>) :
            m_coro(coro), m_receiver(std::move(receiver)),
            m_scheduler(ext::details::extract_start_scheduler(exec::get_env(m_receiver))) {}
        OperationState(const OperationState &) = delete;
        OperationState(OperationState &&) = delete;
        OperationState & operator=(const OperationState &) = delete;
        OperationState & operator=(OperationState &&) = delete;
        void start() & noexcept
        {
            const auto & outer_env = exec::get_env(m_receiver);
            m_context = {
                ext::details::TaskSchedulerRef::from(m_scheduler),
                m_stop_bridge.activate(exec::get_stop_token(outer_env)),
                ext::details::extract_memory_resource(outer_env),
            };
            if (m_context.m_stop_token.stop_requested()) { (void)on_stopped(this); return; }
            auto & promise = m_coro.promise();
            promise.m_context_p = std::addressof(m_context);
            promise.m_continuation = {this, &on_done, &on_stopped};
            m_coro.resume();
        }
    private:
        std::coroutine_handle<promise_type> m_coro;
        Receiver m_receiver;
        LCF_ASYNC_NO_UNIQUE_ADDRESS StartScheduler m_scheduler;
        LCF_ASYNC_NO_UNIQUE_ADDRESS ext::details::StopTokenBridge<OuterStopToken> m_stop_bridge {};
        ext::details::TaskContext m_context {};
    };
public:
    using sender_concept = protocols::sender_t;
    using completion_signatures = protocols::completion_signatures<
        ValueSignature, exec::set_error_t(std::exception_ptr), exec::set_stopped_t()>;
public:
    ~task() noexcept { if (m_coro) { m_coro.destroy(); } }
    task() noexcept = default;
    task(const task &) = delete;
    task(task && other) noexcept : m_coro(std::exchange(other.m_coro, {})) {}
    task & operator=(const task &) = delete;
    task & operator=(task && other) noexcept
    {
        if (this == std::addressof(other)) { return *this; }
        if (m_coro) { m_coro.destroy(); }
        m_coro = std::exchange(other.m_coro, {});
        return *this;
    }
public:
    Attrs get_env() const noexcept { return {}; }
    template <receiver_c Receiver>
    OperationState<Receiver> connect(Receiver receiver) && noexcept(
        std::is_nothrow_constructible_v<OperationState<Receiver>, std::coroutine_handle<promise_type>, Receiver>)
    { return OperationState<Receiver> {std::exchange(m_coro, {}), std::move(receiver)}; }
private:
    explicit task(std::coroutine_handle<promise_type> coro) noexcept : m_coro(coro) {}
private:
    std::coroutine_handle<promise_type> m_coro {};
};

} // namespace lcf::async::exec
