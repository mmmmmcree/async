#pragma once

#include <async/runtime/declarations/tokens.h>
#include <async/runtime/scheduling/SchedulerHandle.h>

#include <cassert>
#include <type_traits>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <rejecting_sink_c Sink, bool has_local_target>
requires scheduling_record_c<typename Sink::value_t>
class SubmissionPort
{
    using SchedulerHandle = ::lcf::async::SchedulerHandle<Sink>;
    using DomainState = std::conditional_t<has_local_target, SchedulerToken, std::uint32_t>;
public:
    ~SubmissionPort() noexcept = default;
    SubmissionPort() = delete;
    SubmissionPort(Sink & sink, std::uint32_t domain_id, Priority priority) noexcept requires (not has_local_target) :
        m_sink_p(std::addressof(sink)), m_domain(domain_id), m_priority(priority) {}
    SubmissionPort(Sink & sink, PortToken port_token, Priority priority) noexcept requires has_local_target :
        m_sink_p(std::addressof(sink)), m_domain(port_token.getSchedulerToken()), m_priority(priority) {}
    SubmissionPort(const SubmissionPort &) noexcept = default;
    SubmissionPort(SubmissionPort &&) noexcept = default;
    SubmissionPort & operator=(const SubmissionPort &) noexcept = default;
    SubmissionPort & operator=(SubmissionPort &&) noexcept = default;
public:
    SchedulerHandle getSchedulerHandle(SchedulerToken scheduler_token) const noexcept
    {
        assert(scheduler_token.getDomainId() == this->getDomainId());
        return SchedulerHandle {*m_sink_p, scheduler_token.getIndex(), m_priority};
    }
    SchedulerHandle getSchedulerHandle(PortToken port_token) const noexcept
    { return this->getSchedulerHandle(port_token.getSchedulerToken()); }
    SchedulerHandle getPortSchedulerHandle() const noexcept requires has_local_target
    { return this->getSchedulerHandle(m_domain); }
    Priority getPriority() const noexcept { return m_priority; }
private:
    std::uint32_t getDomainId() const noexcept
    {
        if constexpr (has_local_target) { return m_domain.getDomainId(); }
        else { return m_domain; }
    }
private:
    Sink * m_sink_p;
    DomainState m_domain;
    Priority m_priority;
};

} // namespace lcf::async
