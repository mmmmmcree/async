#pragma once

#include <async/config/macros.h>
#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/execution/scope.h>
#include <async/protocol.h>

#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <exception>
#include <memory>
#include <memory_resource>
#include <new>
#include <optional>
#include <system_error>
#include <type_traits>
#include <utility>

namespace lcf::async::exec::ext::details {

template <typename Error>
std::exception_ptr to_exception_ptr(Error && error) noexcept
{
    using Decayed = std::remove_cvref_t<Error>;
    if constexpr (std::same_as<Decayed, std::exception_ptr>) { return std::forward<Error>(error); }
    else if constexpr (std::same_as<Decayed, std::error_code>) { return std::make_exception_ptr(std::system_error(error)); }
    else { return std::make_exception_ptr(std::forward<Error>(error)); }
}

struct TaskScheduleCallback
{
    void * m_state_p = nullptr;
    void (*m_on_value_f)(void *) noexcept = nullptr;
    void (*m_on_error_f)(void *, std::exception_ptr) noexcept = nullptr;
    void (*m_on_stopped_f)(void *) noexcept = nullptr;
    inplace_stop_token (*m_get_stop_token_f)(void *) noexcept = nullptr;
};

class TypeErasedScheduleReceiver
{
    struct Env
    {
        const TaskScheduleCallback * m_callback_p;
        inplace_stop_token query(exec::get_stop_token_t) const noexcept
        { return m_callback_p->m_get_stop_token_f(m_callback_p->m_state_p); }
    };
public:
    using receiver_concept = protocols::receiver_t;
    explicit TypeErasedScheduleReceiver(const TaskScheduleCallback & callback) noexcept :
        m_callback_p(std::addressof(callback)) {}
    Env get_env() const noexcept { return {m_callback_p}; }
    void set_value() && noexcept { m_callback_p->m_on_value_f(m_callback_p->m_state_p); }
    template <typename Error>
    void set_error(Error && error) && noexcept
    { m_callback_p->m_on_error_f(m_callback_p->m_state_p, to_exception_ptr(std::forward<Error>(error))); }
    void set_stopped() && noexcept { m_callback_p->m_on_stopped_f(m_callback_p->m_state_p); }
private:
    const TaskScheduleCallback * m_callback_p;
};

class TaskScheduleSender;

class TaskSchedulerRef
{
    friend class TaskScheduleSender;
    static constexpr std::size_t k_sbo_size = 128;

    struct VTable
    {
        const void * m_type_tag_p;
        bool (*m_equals_f)(const void *, const void *) noexcept;
        void (*m_construct_f)(const void *, void *, const TaskScheduleCallback &, void *&, bool &, std::exception_ptr &) noexcept;
        void (*m_start_f)(void *) noexcept;
        void (*m_destroy_f)(void *, bool) noexcept;
    };
    template <typename Scheduler>
    inline static constexpr int k_type_tag = 0;

    template <typename Scheduler>
    static const VTable & vtable_for() noexcept
    {
        using Op = exec::connect_result_t<exec::schedule_result_t<Scheduler>, TypeErasedScheduleReceiver>;
        static constexpr VTable table {
            .m_type_tag_p = &k_type_tag<Scheduler>,
            .m_equals_f = [](const void * left_p, const void * right_p) noexcept -> bool {
                return *static_cast<const Scheduler *>(left_p) == *static_cast<const Scheduler *>(right_p);
            },
            .m_construct_f = [](const void * sched_p, void * storage_p, const TaskScheduleCallback & callback,
                void *& op_p, bool & heap, std::exception_ptr & init_error) noexcept {
                try {
                    const auto & scheduler = *static_cast<const Scheduler *>(sched_p);
                    if constexpr (sizeof(Op) <= k_sbo_size and alignof(Op) <= alignof(std::max_align_t)) {
                        op_p = ::new (storage_p) Op(exec::connect(exec::schedule(scheduler), TypeErasedScheduleReceiver {callback}));
                        heap = false;
                    } else {
                        (void)storage_p;
                        op_p = new Op(exec::connect(exec::schedule(scheduler), TypeErasedScheduleReceiver {callback}));
                        heap = true;
                    }
                } catch (...) {
                    op_p = nullptr;
                    heap = false;
                    init_error = std::current_exception();
                }
            },
            .m_start_f = [](void * op_p) noexcept { exec::start(*static_cast<Op *>(op_p)); },
            .m_destroy_f = [](void * op_p, bool heap) noexcept {
                auto * typed_p = static_cast<Op *>(op_p);
                if (heap) { delete typed_p; }
                else { std::destroy_at(typed_p); }
            },
        };
        return table;
    }
public:
    using scheduler_concept = protocols::scheduler_t;
    ~TaskSchedulerRef() noexcept = default;
    TaskSchedulerRef() noexcept = default;
    TaskSchedulerRef(const TaskSchedulerRef &) noexcept = default;
    TaskSchedulerRef(TaskSchedulerRef &&) noexcept = default;
    TaskSchedulerRef & operator=(const TaskSchedulerRef &) noexcept = default;
    TaskSchedulerRef & operator=(TaskSchedulerRef &&) noexcept = default;

    template <scheduler_c Scheduler>
    static TaskSchedulerRef from(const Scheduler & scheduler) noexcept
    {
        using Decayed = std::remove_cvref_t<Scheduler>;
        if constexpr (std::same_as<Decayed, TaskSchedulerRef>) { return scheduler; }
        else { return TaskSchedulerRef {std::addressof(scheduler), &vtable_for<Decayed>()}; }
    }
    bool isInline() const noexcept { return m_vtable_p == nullptr; }
    template <typename Scheduler>
    bool isSame(const Scheduler & other) const noexcept
    {
        using Decayed = std::remove_cvref_t<Scheduler>;
        if constexpr (std::same_as<Decayed, TaskSchedulerRef>) { return *this == other; }
        else {
            return m_vtable_p != nullptr
                and m_vtable_p->m_type_tag_p == &k_type_tag<Decayed>
                and m_vtable_p->m_equals_f(m_scheduler_p, std::addressof(other));
        }
    }
    TaskScheduleSender schedule() const noexcept;
    bool operator==(const TaskSchedulerRef & other) const noexcept
    {
        if (m_vtable_p != other.m_vtable_p) { return false; }
        return m_vtable_p == nullptr or m_vtable_p->m_equals_f(m_scheduler_p, other.m_scheduler_p);
    }
private:
    TaskSchedulerRef(const void * scheduler_p, const VTable * vtable_p) noexcept :
        m_scheduler_p(scheduler_p), m_vtable_p(vtable_p) {}
private:
    const void * m_scheduler_p = nullptr;
    const VTable * m_vtable_p = nullptr;
};

class TaskScheduleSender
{
    struct Env
    {
        TaskSchedulerRef m_scheduler;
        TaskSchedulerRef query(exec::get_completion_scheduler_t<exec::set_value_t>) const noexcept { return m_scheduler; }
    };
    template <typename Receiver>
    class Operation
    {
        static void on_value(void * p) noexcept { exec::set_value(std::move(static_cast<Operation *>(p)->m_receiver)); }
        static void on_error(void * p, std::exception_ptr e) noexcept { exec::set_error(std::move(static_cast<Operation *>(p)->m_receiver), std::move(e)); }
        static void on_stopped(void * p) noexcept { exec::set_stopped(std::move(static_cast<Operation *>(p)->m_receiver)); }
        static inplace_stop_token get_token(void * p) noexcept
        {
            auto & self = *static_cast<Operation *>(p);
            using Token = std::remove_cvref_t<decltype(exec::get_stop_token(exec::get_env(self.m_receiver)))>;
            if constexpr (std::same_as<Token, inplace_stop_token>) { return exec::get_stop_token(exec::get_env(self.m_receiver)); }
            else { return {}; }
        }
    public:
        using operation_state_concept = protocols::operation_state_t;
        ~Operation() noexcept { if (m_op_p) { m_scheduler.m_vtable_p->m_destroy_f(m_op_p, m_heap); } }
        Operation() = delete;
        Operation(TaskSchedulerRef scheduler, Receiver receiver) noexcept(std::is_nothrow_move_constructible_v<Receiver>) :
            m_scheduler(scheduler), m_receiver(std::move(receiver)),
            m_callback {this, &on_value, &on_error, &on_stopped, &get_token}
        {
            if (not m_scheduler.isInline()) {
                m_scheduler.m_vtable_p->m_construct_f(m_scheduler.m_scheduler_p, m_storage, m_callback, m_op_p, m_heap, m_init_error);
            }
        }
        Operation(const Operation &) = delete;
        Operation(Operation &&) = delete;
        Operation & operator=(const Operation &) = delete;
        Operation & operator=(Operation &&) = delete;
        void start() & noexcept
        {
            if (m_init_error) { exec::set_error(std::move(m_receiver), std::move(m_init_error)); return; }
            if (m_scheduler.isInline()) {
                if (exec::get_stop_token(exec::get_env(m_receiver)).stop_requested()) { exec::set_stopped(std::move(m_receiver)); }
                else { exec::set_value(std::move(m_receiver)); }
                return;
            }
            m_scheduler.m_vtable_p->m_start_f(m_op_p);
        }
    private:
        TaskSchedulerRef m_scheduler;
        Receiver m_receiver;
        TaskScheduleCallback m_callback;
        alignas(std::max_align_t) std::byte m_storage[TaskSchedulerRef::k_sbo_size];
        void * m_op_p = nullptr;
        bool m_heap = false;
        std::exception_ptr m_init_error {};
    };
public:
    using sender_concept = protocols::sender_t;
    using completion_signatures = protocols::completion_signatures<
        exec::set_value_t(), exec::set_error_t(std::exception_ptr), exec::set_stopped_t()>;
    explicit TaskScheduleSender(TaskSchedulerRef scheduler) noexcept : m_scheduler(scheduler) {}
    Env get_env() const noexcept { return {m_scheduler}; }
    template <typename Receiver>
    Operation<Receiver> connect(Receiver receiver) const noexcept(std::is_nothrow_move_constructible_v<Receiver>)
    { return Operation<Receiver> {m_scheduler, std::move(receiver)}; }
private:
    TaskSchedulerRef m_scheduler;
};

inline TaskScheduleSender TaskSchedulerRef::schedule() const noexcept { return TaskScheduleSender {*this}; }

struct TaskContext
{
    TaskSchedulerRef m_scheduler {};
    inplace_stop_token m_stop_token {};
    std::pmr::memory_resource * m_memory_p = std::pmr::get_default_resource();
};

class TaskPromiseEnv
{
public:
    explicit TaskPromiseEnv(const TaskContext * context_p) noexcept : m_context_p(context_p) {}
    TaskSchedulerRef query(exec::get_start_scheduler_t) const noexcept { return m_context_p ? m_context_p->m_scheduler : TaskSchedulerRef {}; }
    TaskSchedulerRef query(exec::get_scheduler_t) const noexcept { return m_context_p ? m_context_p->m_scheduler : TaskSchedulerRef {}; }
    inplace_stop_token query(exec::get_stop_token_t) const noexcept { return m_context_p ? m_context_p->m_stop_token : inplace_stop_token {}; }
    std::pmr::polymorphic_allocator<std::byte> query(exec::get_allocator_t) const noexcept
    { return {m_context_p ? m_context_p->m_memory_p : std::pmr::get_default_resource()}; }
private:
    const TaskContext * m_context_p;
};

struct TaskContinuation
{
    void * m_state_p = nullptr;
    std::coroutine_handle<> (*m_on_done_f)(void *) noexcept = nullptr;
    std::coroutine_handle<> (*m_on_stopped_f)(void *) noexcept = nullptr;
};

template <typename OuterStopToken>
class StopTokenBridge
{
    struct Forward { inplace_stop_source * m_p; void operator()() const noexcept { m_p->request_stop(); } };
    using Callback = stop_callback_for_t<OuterStopToken, Forward>;
public:
    inplace_stop_token activate(OuterStopToken token) noexcept
    {
        if (not token.stop_possible()) { return {}; }
        m_callback.emplace(std::move(token), Forward {std::addressof(m_source)});
        return m_source.get_token();
    }
    void reset() noexcept { m_callback.reset(); }
private:
    inplace_stop_source m_source {};
    std::optional<Callback> m_callback {};
};

template <>
class StopTokenBridge<inplace_stop_token>
{
public:
    inplace_stop_token activate(inplace_stop_token token) noexcept { return token; }
    void reset() noexcept {}
};

template <>
class StopTokenBridge<never_stop_token>
{
public:
    inplace_stop_token activate(never_stop_token) noexcept { return {}; }
    void reset() noexcept {}
};

template <typename Env>
auto extract_start_scheduler(const Env & env) noexcept
{
    if constexpr (requires { exec::get_start_scheduler(env); }) { return exec::get_start_scheduler(env); }
    else if constexpr (requires { exec::get_scheduler(env); }) { return exec::get_scheduler(env); }
    else { return TaskSchedulerRef {}; }
}

template <typename Env>
std::pmr::memory_resource * extract_memory_resource(const Env & env) noexcept
{
    if constexpr (requires { exec::get_allocator(env); }) {
        const auto alloc = exec::get_allocator(env);
        if constexpr (requires { { alloc.resource() } -> std::convertible_to<std::pmr::memory_resource *>; }) {
            return alloc.resource();
        }
    }
    return std::pmr::get_default_resource();
}

} // namespace lcf::async::exec::ext::details
