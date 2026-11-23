#pragma once

#include <async/runtime/declarations/tokens.h>
#include <async/runtime/scheduling/SchedulerHandle.h>
#include <async/core/sink/declarations/concepts.h>

#include <cassert>
#include <cstdint>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <rejecting_sink_c Sink, bool has_local_target>
class SubmissionPort;

template <rejecting_sink_c Sink>
class SubmissionPort<Sink, false>
{
    using SchedulerHandle = ::lcf::async::SchedulerHandle<Sink>;
public:
    ~SubmissionPort() noexcept = default;
    SubmissionPort() = delete;
    SubmissionPort(Sink & sink, std::uint32_t domain_id, Priority priority) noexcept :
        m_sink_p(&sink), m_domain_id(domain_id), m_priority(priority) {}
    SubmissionPort(const SubmissionPort &) noexcept = default;
    SubmissionPort(SubmissionPort &&) noexcept = default;
    SubmissionPort & operator=(const SubmissionPort &) noexcept = default;
    SubmissionPort & operator=(SubmissionPort &&) noexcept = default;
public:
    SchedulerHandle getSchedulerHandle(SchedulerToken scheduler_token) const noexcept
    {
        assert(scheduler_token.getDomainId() == m_domain_id);
        return SchedulerHandle {*m_sink_p, scheduler_token.getIndex(), m_priority};
    }
    SchedulerHandle getSchedulerHandle(PortToken port_token) const noexcept { return this->getSchedulerHandle(port_token.getSchedulerToken()); }
    Priority getPriority() const noexcept { return m_priority; }
private:
    Sink * m_sink_p;
    std::uint32_t m_domain_id;
    Priority m_priority;
};

template <rejecting_sink_c Sink>
class SubmissionPort<Sink, true>
{
    using SchedulerHandle = ::lcf::async::SchedulerHandle<Sink>;
public:
    ~SubmissionPort() noexcept = default;
    SubmissionPort() = delete;
    SubmissionPort(Sink & sink, PortToken port_token, Priority priority) noexcept :
        m_sink_p(&sink), m_domain_id(port_token.getDomainId()), m_scheduler_token(port_token.getSchedulerToken()), m_priority(priority) {}
    SubmissionPort(const SubmissionPort &) noexcept = default;
    SubmissionPort(SubmissionPort &&) noexcept = default;
    SubmissionPort & operator=(const SubmissionPort &) noexcept = default;
    SubmissionPort & operator=(SubmissionPort &&) noexcept = default;
public:
    SchedulerHandle getSchedulerHandle(SchedulerToken scheduler_token) const noexcept
    {
        assert(scheduler_token.getDomainId() == m_domain_id);
        return SchedulerHandle {*m_sink_p, scheduler_token.getIndex(), m_priority};
    }
    SchedulerHandle getSchedulerHandle(PortToken port_token) const noexcept { return this->getSchedulerHandle(port_token.getSchedulerToken()); }
    SchedulerHandle getPortSchedulerHandle() const noexcept { return this->getSchedulerHandle(m_scheduler_token); }
    Priority getPriority() const noexcept { return m_priority; }
private:
    Sink * m_sink_p;
    std::uint32_t m_domain_id;
    SchedulerToken m_scheduler_token;
    Priority m_priority;
};

} // namespace lcf::async
