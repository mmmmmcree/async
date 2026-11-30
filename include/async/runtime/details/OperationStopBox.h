#pragma once

#include <async/execution/scope.h>

#include <optional>

namespace lcf::async::details {

template <typename StopToken, typename Operation>
class OperationStopBox
{
    struct Callback
    {
        Operation * m_operation_p;
        void operator()() const noexcept { m_operation_p->onStop(); }
    };
    using StopCallback = exec::stop_callback_for_t<StopToken, Callback>;
public:
    void activate(const StopToken & stop_token, Operation * operation_p) noexcept
    {
        if (stop_token.stop_possible()) {
            m_callback.emplace(stop_token, Callback {operation_p});
        }
    }
    void reset() noexcept { m_callback.reset(); }
private:
    std::optional<StopCallback> m_callback {};
};

template <typename StopToken, typename Operation>
requires exec::unstoppable_token<StopToken>
class OperationStopBox<StopToken, Operation>
{
public:
    void activate(const StopToken &, Operation *) noexcept {}
    void reset() noexcept {}
};

} // namespace lcf::async::details
