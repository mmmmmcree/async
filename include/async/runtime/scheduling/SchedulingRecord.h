#pragma once

#include <async/config/macros.h>
#include <async/core/executable/declarations/concepts.h>
#include <async/queue/declarations/concepts.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <chrono>
#include <cstdint>
#include <memory>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <cancellable_executable_c Executable>
class SchedulingRecord
{
public:
    using executable_t = Executable;
public:
    ~SchedulingRecord() noexcept = default;
    SchedulingRecord() = delete;
    explicit SchedulingRecord(Executable & executable) noexcept : m_executable_p(std::addressof(executable)) {}
    SchedulingRecord(const SchedulingRecord &) = delete;
    SchedulingRecord(SchedulingRecord &&) = delete;
    SchedulingRecord & operator=(const SchedulingRecord &) = delete;
    SchedulingRecord & operator=(SchedulingRecord &&) = delete;
public:
    Executable & getExecutable() const noexcept { return *m_executable_p; }
    std::uint32_t getSchedulerIndex() const noexcept { return m_scheduler_index; }
    Priority getPriority() const noexcept { return m_priority; }
    void setSchedulerIndex(std::uint32_t index) noexcept { m_scheduler_index = index; }
    void setPriority(Priority priority) noexcept { m_priority = priority; }
    SchedulingRecord * getNext() const noexcept { return m_next_p; }
    void setNext(SchedulingRecord * next_p) noexcept { m_next_p = next_p; }
private:
    Executable * m_executable_p;
    SchedulingRecord * m_next_p = nullptr;
    std::uint32_t m_scheduler_index = 0;
    Priority m_priority = Priority::eNormal;
};

template <cancellable_executable_c Executable, template <typename, typename> typename TimedQueue>
class TimedSchedulingRecord
{
    using Link = queue::intrusive::ordered_link_t<TimedQueue, TimedSchedulingRecord>;
public:
    using clock_t = std::chrono::steady_clock;
    using executable_t = Executable;
    using link_t = Link;
public:
    ~TimedSchedulingRecord() noexcept = default;
    TimedSchedulingRecord() = delete;
    TimedSchedulingRecord(Executable & executable, clock_t::time_point deadline) noexcept :
        m_executable_p(std::addressof(executable)), m_deadline(deadline) {}
    TimedSchedulingRecord(const TimedSchedulingRecord &) = delete;
    TimedSchedulingRecord(TimedSchedulingRecord &&) = delete;
    TimedSchedulingRecord & operator=(const TimedSchedulingRecord &) = delete;
    TimedSchedulingRecord & operator=(TimedSchedulingRecord &&) = delete;
public:
    Executable & getExecutable() const noexcept { return *m_executable_p; }
    clock_t::time_point getDeadline() const noexcept { return m_deadline; }
    void setDeadline(clock_t::time_point deadline) noexcept { m_deadline = deadline; }
    Link & getOrderedLink() noexcept { return m_link; }
    const Link & getOrderedLink() const noexcept { return m_link; }
private:
    Executable * m_executable_p;
    clock_t::time_point m_deadline;
    Link m_link {};
};

} // namespace lcf::async
