#pragma once

#include <async/execution/operations.h>
#include <async/execution/queries.h>
#include <async/protocols/receiver.h>

#include <concepts>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

struct OperationCompletion
{
    void finish() noexcept { m_finish_f(*this); }

    void (*m_finish_f)(OperationCompletion &) noexcept = nullptr;
};

template <typename Receiver>
class OperationReceiver
{
public:
    using receiver_concept = protocols::receiver_t;
public:
    ~OperationReceiver() noexcept = default;
    OperationReceiver() = delete;
    OperationReceiver(OperationCompletion * completion_p, Receiver receiver) noexcept(std::is_nothrow_move_constructible_v<Receiver>) :
        m_completion_p(completion_p), m_receiver(std::move(receiver)) {}
    OperationReceiver(const OperationReceiver &) = default;
    OperationReceiver(OperationReceiver &&) = default;
    OperationReceiver & operator=(const OperationReceiver &) = default;
    OperationReceiver & operator=(OperationReceiver &&) = default;
public:
    decltype(auto) get_env() const noexcept { return exec::get_env(m_receiver); }
    template <typename... Values>
    requires std::invocable<exec::set_value_t, Receiver &&, Values...>
    void set_value(Values &&... values) && noexcept { this->complete(exec::set_value, std::forward<Values>(values)...); }
    template <typename Error>
    requires std::invocable<exec::set_error_t, Receiver &&, Error>
    void set_error(Error && error) && noexcept { this->complete(exec::set_error, std::forward<Error>(error)); }
    void set_stopped() && noexcept requires std::invocable<exec::set_stopped_t, Receiver &&>
    { this->complete(exec::set_stopped); }
private:
    template <typename Completion, typename... Arguments>
    void complete(Completion completion, Arguments &&... arguments) noexcept
    {
        auto * const operation_completion_p = m_completion_p;
        completion(std::move(m_receiver), std::forward<Arguments>(arguments)...);
        operation_completion_p->finish();
    }
private:
    OperationCompletion * m_completion_p;
    Receiver m_receiver;
};

} // namespace lcf::async::details
