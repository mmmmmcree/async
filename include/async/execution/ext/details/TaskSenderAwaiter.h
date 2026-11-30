#pragma once

#include <async/config/macros.h>
#include <async/core/EnumFlags.h>
#include <async/execution/ext/details/TaskSchedulerRef.h>
#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/protocol.h>

#include <atomic>
#include <coroutine>
#include <cstdint>
#include <exception>
#include <optional>
#include <tuple>
#include <type_traits>
#include <utility>

namespace lcf::async::exec::ext::details {

template <typename... Args>
struct ValuePack { using type = std::tuple<std::remove_cvref_t<Args>...>; };
template <>
struct ValuePack<> { using type = void; };
template <typename Single>
struct ValuePack<Single> { using type = std::remove_cvref_t<Single>; };

template <typename Signatures>
struct ExtractValueType;

template <typename... Sigs>
struct ExtractValueType<protocols::completion_signatures<Sigs...>>
{
    template <typename... Rest> struct Find { using type = void; };
    template <typename... Args, typename... Rest>
    struct Find<exec::set_value_t(Args...), Rest...> { using type = typename ValuePack<Args...>::type; };
    template <typename First, typename... Rest>
    struct Find<First, Rest...> { using type = typename Find<Rest...>::type; };
    using type = typename Find<Sigs...>::type;
};

template <typename Sender>
bool sender_completes_on_task_scheduler(const Sender & sender, TaskPromiseEnv env, TaskSchedulerRef task_scheduler) noexcept
{
    if (task_scheduler.isInline()) { return true; }
    if constexpr (requires { exec::get_completion_scheduler<exec::set_value_t>(exec::get_env(sender), env); }) {
        return task_scheduler.isSame(exec::get_completion_scheduler<exec::set_value_t>(exec::get_env(sender), env));
    } else if constexpr (requires { exec::get_completion_scheduler<exec::set_value_t>(exec::get_env(sender)); }) {
        return task_scheduler.isSame(exec::get_completion_scheduler<exec::set_value_t>(exec::get_env(sender)));
    } else {
        return false;
    }
}

template <typename Sender, typename ParentPromise>
class SenderAwaiter
{
    enum class State : std::uint8_t
    {
        eNone = 0,
        eNeedsReschedule = 1u << 0,
        eStopped = 1u << 1,
    };

    using Value = typename ExtractValueType<protocols::completion_signatures_of_t<Sender, TaskPromiseEnv>>::type;

    struct RescheduleReceiver
    {
        using receiver_concept = protocols::receiver_t;
        SenderAwaiter * m_awaiter_p;

        TaskPromiseEnv get_env() const noexcept { return TaskPromiseEnv {m_awaiter_p->m_context_p}; }
        void set_value() && noexcept { m_awaiter_p->finish(); }
        template <typename Error>
        void set_error(Error && error) && noexcept
        {
            if (not m_awaiter_p->m_state_flags.test(State::eStopped) and not m_awaiter_p->m_exception) {
                m_awaiter_p->m_exception = to_exception_ptr(std::forward<Error>(error));
            }
            m_awaiter_p->finish();
        }
        void set_stopped() && noexcept { m_awaiter_p->m_state_flags.set(State::eStopped); m_awaiter_p->finish(); }
    };

    struct AwaitReceiver
    {
        using receiver_concept = protocols::receiver_t;
        SenderAwaiter * m_awaiter_p;

        TaskPromiseEnv get_env() const noexcept { return TaskPromiseEnv {m_awaiter_p->m_context_p}; }
        void set_value() && noexcept requires std::is_void_v<Value> { m_awaiter_p->onChildComplete(); }
        template <typename... Args>
        requires (not std::is_void_v<Value>) and (sizeof...(Args) >= 1)
        void set_value(Args &&... args) && noexcept
        {
            try { m_awaiter_p->m_result.m_value.emplace(std::forward<Args>(args)...); }
            catch (...) { m_awaiter_p->m_exception = std::current_exception(); }
            m_awaiter_p->onChildComplete();
        }
        template <typename Error>
        void set_error(Error && error) && noexcept
        {
            m_awaiter_p->m_exception = to_exception_ptr(std::forward<Error>(error));
            m_awaiter_p->onChildComplete();
        }
        void set_stopped() && noexcept { m_awaiter_p->m_state_flags.set(State::eStopped); m_awaiter_p->finish(); }
    };

    struct EmptyResult {};
    struct ValueResult { std::optional<Value> m_value {}; };
    using ResultHolder = std::conditional_t<std::is_void_v<Value>, EmptyResult, ValueResult>;
    using ChildOp = exec::connect_result_t<Sender, AwaitReceiver>;
    using RescheduleOp = exec::connect_result_t<TaskScheduleSender, RescheduleReceiver>;
public:
    ~SenderAwaiter() noexcept = default;
    SenderAwaiter(Sender && sender, const TaskContext * context_p) :
        m_context_p(context_p),
        m_state_flags(sender_completes_on_task_scheduler(
            sender, TaskPromiseEnv {context_p}, context_p ? context_p->m_scheduler : TaskSchedulerRef {})
                ? State::eNone : State::eNeedsReschedule),
        m_op(exec::connect(std::forward<Sender>(sender), AwaitReceiver {this})),
        m_reschedule_op(exec::connect(
            exec::schedule(m_state_flags.test(State::eNeedsReschedule) and context_p ? context_p->m_scheduler : TaskSchedulerRef {}),
            RescheduleReceiver {this})) {}
    SenderAwaiter(const SenderAwaiter &) = delete;
    SenderAwaiter(SenderAwaiter &&) = delete;
    SenderAwaiter & operator=(const SenderAwaiter &) = delete;
    SenderAwaiter & operator=(SenderAwaiter &&) = delete;
public:
    bool await_ready() const noexcept { return false; }
    std::coroutine_handle<> await_suspend(std::coroutine_handle<ParentPromise> coro) noexcept
    {
        m_coro = coro;
        exec::start(m_op);
        if (m_state.exchange(1, std::memory_order_acq_rel) == 1) {
            return m_state_flags.test(State::eStopped) ? coro.promise().unhandled_stopped() : coro;
        }
        return std::noop_coroutine();
    }
    Value await_resume()
    {
        if (m_exception) { std::rethrow_exception(std::move(m_exception)); }
        if constexpr (not std::is_void_v<Value>) { return std::move(*m_result.m_value); }
    }
private:
    void onChildComplete() noexcept
    {
        if (m_state_flags.test(State::eNeedsReschedule)) { exec::start(m_reschedule_op); }
        else { this->finish(); }
    }
    void finish() noexcept
    {
        if (m_state.exchange(1, std::memory_order_acq_rel) == 0) { return; }
        const auto coro = m_coro;
        const bool stopped = m_state_flags.test(State::eStopped);
        if (stopped) { coro.promise().unhandled_stopped().resume(); }
        else { coro.resume(); }
    }
private:
    const TaskContext * m_context_p;
    std::coroutine_handle<ParentPromise> m_coro {};
    std::atomic<std::uint8_t> m_state {0};
    EnumFlags<State> m_state_flags = State::eNone;
    std::exception_ptr m_exception {};
    LCF_ASYNC_NO_UNIQUE_ADDRESS ResultHolder m_result {};
    ChildOp m_op;
    RescheduleOp m_reschedule_op;
};

} // namespace lcf::async::exec::ext::details
