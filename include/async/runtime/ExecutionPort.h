#pragma once

#include <async/config/macros.h>
#include <async/core/driver/declarations/structs.h>

#include <cstddef>
#include <memory>
#include <stop_token>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Context, bool is_owner>
class ExecutionPort
{
public:
    ~ExecutionPort() noexcept = default;
    ExecutionPort() = delete;
    explicit ExecutionPort(Context & context) noexcept requires is_owner : m_context_p(std::addressof(context)) {}
    ExecutionPort(Context & context, std::size_t index) noexcept requires (not is_owner) :
        m_context_p(std::addressof(context)), m_index(index) {}
    ExecutionPort(const ExecutionPort &) noexcept = default;
    ExecutionPort(ExecutionPort &&) noexcept = default;
    ExecutionPort & operator=(const ExecutionPort &) noexcept = default;
    ExecutionPort & operator=(ExecutionPort &&) noexcept = default;
public:
    StepReport executeOne() noexcept
    {
        if constexpr (is_owner) { return m_context_p->stepOwner(true); }
        else { return m_context_p->executeOne(m_index); }
    }
    bool canWait() const noexcept
    {
        if constexpr (is_owner) { return m_context_p->canWaitOwner(true); }
        else { return m_context_p->canWaitPort(m_index); }
    }
    StepReport waitAndExecuteOne(std::stop_token stop = {}) noexcept
    {
        const std::stop_callback wake {stop, [context_p = m_context_p]() noexcept { context_p->m_context_signal.notifyAll(); }};
        while (true) {
            const auto observed = m_context_p->m_context_signal.observe();
            if (stop.stop_requested()) { return StepReport::make_from_stopped(); }
            const StepReport report = this->executeOne();
            switch (report.getResult()) {
                case StepResult::eIdle: { m_context_p->m_context_signal.wait(observed); } break;
                case StepResult::eSucceeded: { if (report.getCount() > 0) { return report; } } break;
                case StepResult::eStopped:
                case StepResult::eFailed: return report;
            }
        }
    }
private:
    Context * m_context_p;
    std::size_t m_index = 0;
};

} // namespace lcf::async
