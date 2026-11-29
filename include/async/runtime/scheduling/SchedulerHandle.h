#pragma once

#include <async/core/sink/declarations/concepts.h>
#include <async/runtime/scheduling/details/ScheduleSender.h>

#include <cstdint>
#include <memory>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <rejecting_sink_c Sink>
requires scheduling_record_c<typename Sink::value_t>
class SchedulerHandle
{
    using Sender = details::ScheduleSender<SchedulerHandle>;
public:
    using scheduler_concept = protocols::scheduler_t;
    using record_t = typename Sink::value_t;
    using executable_t = typename record_t::executable_t;
public:
    ~SchedulerHandle() noexcept = default;
    SchedulerHandle() = delete;
    SchedulerHandle(Sink & sink, std::uint32_t scheduler_index, Priority priority) noexcept :
        m_sink_p(std::addressof(sink)), m_scheduler_index(scheduler_index), m_priority(priority) {}
    SchedulerHandle(const SchedulerHandle &) noexcept = default;
    SchedulerHandle(SchedulerHandle &&) noexcept = default;
    SchedulerHandle & operator=(const SchedulerHandle &) noexcept = default;
    SchedulerHandle & operator=(SchedulerHandle &&) noexcept = default;
    bool operator==(const SchedulerHandle &) const noexcept = default;
public:
    Sender schedule() const noexcept { return Sender {*this}; }
    std::error_code submit(record_t & record) const noexcept
    {
        record.setSchedulerIndex(m_scheduler_index);
        record.setPriority(m_priority);
        return m_sink_p->receive(record);
    }
    SchedulerHandle & setPriority(Priority priority) noexcept { m_priority = priority; return *this; }
    Priority getPriority() const noexcept { return m_priority; }
private:
    Sink * m_sink_p;
    std::uint32_t m_scheduler_index;
    Priority m_priority;
};

} // namespace lcf::async
