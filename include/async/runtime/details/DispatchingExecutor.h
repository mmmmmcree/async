#pragma once

#include <async/core/driver/dispatcher/declarations/concepts.h>
#include <async/core/driver/executor/declarations/concepts.h>
#include <async/core/policy/utils/selected.h>

#include <memory>
#include <span>
#include <utility>

namespace lcf::async::details {

template <request_dispatcher_c Dispatcher, work_executor_c Executor, typename SelectionPolicy>
requires selection_policy_c<SelectionPolicy, std::span<Dispatcher>>
class DispatchingExecutor
{
public:
    ~DispatchingExecutor() noexcept = default;
    DispatchingExecutor() = delete;
    DispatchingExecutor(std::span<Dispatcher> dispatchers, Executor & executor, SelectionPolicy selection_policy = {}) noexcept(
        std::is_nothrow_move_constructible_v<SelectionPolicy>) :
        m_dispatchers(dispatchers), m_dispatch_selection(std::move(selection_policy)), m_executor_p(std::addressof(executor)) {}
    DispatchingExecutor(const DispatchingExecutor &) = delete;
    DispatchingExecutor(DispatchingExecutor &&) = default;
    DispatchingExecutor & operator=(const DispatchingExecutor &) = delete;
    DispatchingExecutor & operator=(DispatchingExecutor &&) = delete;
public:
    ExecutionReport executeOne() noexcept
    {
        const DispatchReport dispatch_report = this->dispatchOne();
        if (const auto ec = dispatch_report.getErrorCode()) { return ExecutionReport::make_from_error_code(ec); }
        const ExecutionReport execution_report = m_executor_p->executeOne();
        if (execution_report.isFailed() or execution_report.isStopped()) { return execution_report; }
        const bool succeeded = dispatch_report.isSucceeded() or execution_report.isSucceeded();
        return succeeded ? ExecutionReport::make_from_succeeded(execution_report.getExecutedCount()) : ExecutionReport {};
    }
private:
    DispatchReport dispatchOne() noexcept
    {
        for (Dispatcher & dispatcher : m_dispatchers | utils::selected(m_dispatch_selection)) {
            const DispatchReport report = dispatcher.dispatchOne();
            if (not report.isIdle()) { return report; }
        }
        return {};
    }
private:
    std::span<Dispatcher> m_dispatchers;
    SelectionPolicy m_dispatch_selection;
    Executor * m_executor_p;
};

} // namespace lcf::async::details
