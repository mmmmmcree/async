#pragma once

#include <async/config/macros.h>
#include <async/queue/intrusive/Queue.h>
#include <async/runtime/declarations/create_info.h>
#include <async/runtime/declarations/structs.h>
#include <async/runtime/details/EventScheduling.h>
#include <async/runtime/details/containers/IndexedHeap.h>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <
    template <typename> typename ReadyQueue = queue::intrusive::Queue,
    template <typename, typename, typename> typename TimerHeap = details::IndexedHeap>
class BasicEventContext
{
    using Scheduling = details::EventScheduling<ReadyQueue, TimerHeap>;
public:
    using clock_t = EventBehaviorHandle::clock_t;
public:
    static StorageRequirements get_storage_requirements(const EventContextInfo & info) noexcept
    { return Scheduling::get_storage_requirements(info.getBehaviorCount(), info.getSourceCount()); }
public:
    ~BasicEventContext() noexcept = default;
    // Registered objects and any publisher using a behavior handle are borrowed.
    // Retain them through shutdown and until all completion callbacks return.
    BasicEventContext() noexcept = default;
    BasicEventContext(const BasicEventContext &) = delete;
    BasicEventContext(BasicEventContext &&) = delete;
    BasicEventContext & operator=(const BasicEventContext &) = delete;
    BasicEventContext & operator=(BasicEventContext &&) = delete;
public:
    std::error_code create(EventContextInfo info) noexcept
    {
        return m_event_scheduling.create(info.getBehaviors(), info.getSources(), info.getMemoryResource(),
            info.getWakeTarget(), info.getSpawnHandle());
    }
    std::error_code start() noexcept { return m_event_scheduling.start(); }
    // Requesting stop is thread-safe. The host drives the queued stop steps.
    void requestStop() noexcept { m_event_scheduling.requestStop(); }
    // Blocking stop of registered behaviors. Native sources and operations
    // that behaviors depend on need independent progress during this wait.
    std::error_code drain() noexcept { return m_event_scheduling.drain(); }
    bool isIdle() const noexcept { return m_event_scheduling.isIdle(); }
    bool isStopped() const noexcept { return m_event_scheduling.isStopped(); }
    bool isStopRequested() const noexcept { return m_event_scheduling.isStopRequested(); }
    bool canWait() const noexcept { return m_event_scheduling.canWait(); }
    StepReport driveOne() noexcept { return m_event_scheduling.driveOne(); }
    // The host polls sources serially. Rotate after every source, including idle ones.
    StepReport pollOneSource() noexcept { return m_event_scheduling.pollOneSource(); }
    std::error_code waitUntil(clock_t::time_point deadline = clock_t::time_point::max()) noexcept
    { return m_event_scheduling.waitUntil(deadline); }
    void wake() noexcept { m_event_scheduling.wake(); }
    clock_t::time_point getWakeTime() const noexcept { return m_event_scheduling.getWakeTime(); }
private:
    Scheduling m_event_scheduling;
};

using EventContext = BasicEventContext<>;

template <typename Context = EventContext>
StorageRequirements EventContextInfo::getStorageRequirements() const noexcept
{ return Context::get_storage_requirements(*this); }

} // namespace lcf::async
