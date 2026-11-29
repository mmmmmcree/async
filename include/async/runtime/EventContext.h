#pragma once

#include <async/config/macros.h>
#include <async/core/error.h>
#include <async/queue/intrusive/Queue.h>
#include <async/runtime/AnyEventBehaviorRef.h>
#include <async/runtime/WakeHandle.h>
#include <async/runtime/declarations/concepts.h>
#include <async/runtime/declarations/create_info.h>
#include <async/runtime/declarations/structs.h>
#include <async/runtime/details/containers/FixedCapacityList.h>
#include <async/runtime/details/containers/IndexedHeap.h>
#include <async/runtime/details/error_handling.h>

#include <condition_variable>
#include <mutex>
#include <utility>
#include <variant>

LCF_ASYNC_EXPORT
namespace lcf::async {

struct DefaultEventContextComponents
{
    template <typename Event>
    using ready_queue_t = queue::intrusive::Queue<Event>;
    template <typename Event, typename Compare, typename Position>
    using timer_heap_t = details::IndexedHeap<Event, Compare, Position>;
};

template <typename Components = DefaultEventContextComponents>
class BasicEventContext
{
public:
    using clock_t = EventBehaviorHandle::clock_t;
public:
    class ReadyEvent
    {
        friend class BasicEventContext;
        struct ConstructionKey {};
    public:
        ~ReadyEvent() noexcept = default;
        ReadyEvent() = delete;
        ReadyEvent(ConstructionKey, BasicEventContext & context, AnyEventBehaviorRef behavior, std::size_t heap_index) noexcept :
            m_context_p(std::addressof(context)), m_behavior(behavior), m_heap_index(heap_index) {}
        ReadyEvent(const ReadyEvent &) = delete;
        ReadyEvent(ReadyEvent &&) = delete;
        ReadyEvent & operator=(const ReadyEvent &) = delete;
        ReadyEvent & operator=(ReadyEvent &&) = delete;
    public:
        ReadyEvent * getNext() const noexcept { return m_next_p; }
        void setNext(ReadyEvent * next_p) noexcept { m_next_p = next_p; }
        // A claimed record must be driven exactly once before it can be claimed again.
        std::error_code driveOne() noexcept { return m_context_p->driveClaimed(*this); }
    private:
        BasicEventContext * m_context_p;
        AnyEventBehaviorRef m_behavior;
        ReadyEvent * m_next_p = nullptr;
        std::size_t m_heap_index;
        clock_t::time_point m_wake_time = clock_t::time_point::max();
        bool m_active = false;
        bool m_claimed = false;
        bool m_queued = false;
        bool m_ready = false;
        bool m_stop_delivered = false;
    };
    class ReadyEventStream
    {
        friend class BasicEventContext;
    public:
        using value_t = ReadyEvent;
    public:
        ~ReadyEventStream() noexcept = default;
        ReadyEventStream() = delete;
        ReadyEventStream(const ReadyEventStream &) = delete;
        ReadyEventStream(ReadyEventStream &&) = delete;
        ReadyEventStream & operator=(const ReadyEventStream &) = delete;
        ReadyEventStream & operator=(ReadyEventStream &&) = delete;
    public:
        ReadyEvent * pullOne() noexcept { return m_context_p->claimReady(); }
        bool isEmpty() const noexcept { return m_context_p->getWakeTime() > clock_t::now(); }
    private:
        explicit ReadyEventStream(BasicEventContext & context) noexcept : m_context_p(std::addressof(context)) {}
    private:
        BasicEventContext * m_context_p;
    };
private:
    struct WakeEarlier
    {
        bool operator()(const ReadyEvent & left, const ReadyEvent & right) const noexcept
        { return left.m_wake_time < right.m_wake_time; }
    };
    struct HeapPosition
    {
        std::size_t & operator()(ReadyEvent & entry) const noexcept { return entry.m_heap_index; }
    };
    using BehaviorRegistrations = details::FixedCapacityList<ReadyEvent>;
    using TimerHeap = typename Components::template timer_heap_t<ReadyEvent, WakeEarlier, HeapPosition>;
    using ReadyQueue = typename Components::template ready_queue_t<ReadyEvent>;
    using SourceRegistrations = details::FixedCapacityList<EventSourceRegistration>;
    static_assert(details::event_timer_heap_c<TimerHeap, ReadyEvent>);
    static_assert(details::event_ready_queue_c<ReadyQueue, ReadyEvent>);
    enum class Phase { eUncreated, eCreated, eStarting, eStarted };
public:
    static StorageRequirements get_storage_requirements(const EventContextInfo & info) noexcept
    {
        const std::size_t behavior_count = info.getBehaviors().size();
        return StorageRequirements::for_type<ReadyEvent>(behavior_count)
            + TimerHeap::get_storage_requirements(behavior_count)
            + StorageRequirements::for_type<EventSourceRegistration>(info.getSources().size());
    }
public:
    ~BasicEventContext() noexcept = default;
    // Registered objects and any publisher using a behavior handle are borrowed.
    // Retain them through shutdown and until all completion callbacks return.
    explicit BasicEventContext(WakeHandle wake_handle = {}) noexcept : m_wake_handle(wake_handle) {}
    BasicEventContext(const BasicEventContext &) = delete;
    BasicEventContext(BasicEventContext &&) = delete;
    BasicEventContext & operator=(const BasicEventContext &) = delete;
    BasicEventContext & operator=(BasicEventContext &&) = delete;
public:
    std::error_code create(const EventContextInfo & info) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_phase != Phase::eUncreated) { return std::make_error_code(std::errc::operation_in_progress); }
        const auto ec = details::try_to_expected([&] {
            const auto behavior_refs = info.getBehaviors();
            const auto sources = info.getSources();
            auto * const resource_p = std::addressof(info.getMemoryResource());
            BehaviorRegistrations behavior_registrations {behavior_refs.size(), {resource_p}};
            TimerHeap timer_heap {behavior_refs.size(), {resource_p}};
            SourceRegistrations source_registrations {sources.size(), {resource_p}};
            for (const auto & behavior_ref : behavior_refs) {
                behavior_registrations.emplace_back(typename ReadyEvent::ConstructionKey {}, *this, behavior_ref, TimerHeap::npos);
            }
            for (const auto & source_registration : sources) { source_registrations.emplace_back(source_registration); }
            m_behavior_registrations = std::move(behavior_registrations);
            m_timer_heap = std::move(timer_heap);
            m_source_registrations = std::move(source_registrations);
        }).error_or(std::error_code {});
        if (ec) { return ec; }
        m_phase = Phase::eCreated;
        return {};
    }
    std::error_code start(SpawnHandle spawn_handle = {}) noexcept
    {
        std::unique_lock lock {m_mutex};
        if (m_phase == Phase::eUncreated) { return std::make_error_code(std::errc::operation_not_permitted); }
        if (m_stopping) { return std::make_error_code(std::errc::operation_canceled); }
        if (m_phase == Phase::eStarting) { return std::make_error_code(std::errc::operation_in_progress); }
        if (m_phase == Phase::eStarted) { return m_start_error; }
        m_phase = Phase::eStarting;
        for (ReadyEvent & entry : m_behavior_registrations) {
            entry.m_active = true;
            ++m_active_count;
            lock.unlock();
            const auto ec = entry.m_behavior.start(EventBehaviorHandle {&entry, &notify}, spawn_handle);
            lock.lock();
            if (ec) { m_start_error = ec; m_stopping = true; }
            if (m_stopping) { break; }
        }
        m_phase = Phase::eStarted;
        if (m_stopping) { this->queueStopsLocked(); }
        this->wakeLocked();
        return m_start_error;
    }
    // Requesting stop is thread-safe. The host drives the queued stop steps.
    void requestStop() noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_phase == Phase::eUncreated or m_stopping) { return; }
        m_stopping = true;
        if (m_phase == Phase::eStarted) { this->queueStopsLocked(); }
        this->wakeLocked();
    }
    // Blocking stop of registered behaviors. Native sources and operations
    // that behaviors depend on need independent progress during this wait.
    std::error_code drain() noexcept
    {
        this->requestStop();
        std::error_code first_error {};
        while (true) {
            if (ReadyEvent * ready_p = m_stream.pullOne()) {
                const auto ec = ready_p->driveOne();
                if (not first_error and ec and ec != errc::no_work) { first_error = ec; }
                continue;
            }
            std::unique_lock lock {m_mutex};
            if (this->isStoppedLocked() and m_ready_queue.isEmpty()) {
                return m_start_error ? m_start_error : first_error;
            }
            const auto deadline = this->getWakeTimeLocked();
            if (deadline == clock_t::time_point::max()) { m_drain_condition.wait(lock); }
            else if (deadline > clock_t::now()) { m_drain_condition.wait_until(lock, deadline); }
        }
    }
    bool isStopped() const noexcept { const std::lock_guard lock {m_mutex}; return this->isStoppedLocked(); }
    // The host polls sources serially. Rotate after every source, including idle ones.
    std::error_code pollOneSource() noexcept
    {
        std::unique_lock lock {m_mutex};
        if (m_phase != Phase::eStarted or m_source_registrations.empty()) { return errc::no_work; }
        const auto source_registration = m_source_registrations[m_next_source_index];
        m_next_source_index = (m_next_source_index + 1) % m_source_registrations.size();
        lock.unlock();
        return source_registration.driveOne();
    }
    ReadyEventStream & getReadyEventStream() noexcept { return m_stream; }
    clock_t::time_point getWakeTime() const noexcept { const std::lock_guard lock {m_mutex}; return this->getWakeTimeLocked(); }
private:
    bool isStoppedLocked() const noexcept { return m_phase != Phase::eStarting and m_active_count == 0 and m_claimed_count == 0; }
    clock_t::time_point getWakeTimeLocked() const noexcept
    {
        if (m_phase != Phase::eStarted) { return clock_t::time_point::max(); }
        if (not m_ready_queue.isEmpty()) { return clock_t::time_point::min(); }
        const ReadyEvent * timer_p = m_timer_heap.top();
        return timer_p ? timer_p->m_wake_time : clock_t::time_point::max();
    }
    void wakeLocked() noexcept { m_drain_condition.notify_all(); m_wake_handle.wake(); }
    bool needsStopLocked(const ReadyEvent & entry) const noexcept { return m_stopping and not entry.m_stop_delivered; }
    void enqueueReadyLocked(ReadyEvent & entry, bool notify = true) noexcept
    {
        if (not entry.m_active or entry.m_claimed or entry.m_queued) { return; }
        if (not entry.m_ready and not this->needsStopLocked(entry)) { return; }
        const bool was_empty = m_ready_queue.isEmpty();
        m_ready_queue.pushBack(entry);
        entry.m_queued = true;
        if (notify and was_empty) { this->wakeLocked(); }
    }
    void queueStopsLocked() noexcept { for (ReadyEvent & entry : m_behavior_registrations) { this->enqueueReadyLocked(entry); } }
    ReadyEvent * claimReady() noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_phase != Phase::eStarted) { return nullptr; }
        if (const ReadyEvent * timer_p = m_timer_heap.top()) {
            const auto now = clock_t::now();
            while (timer_p and timer_p->m_wake_time <= now) {
                ReadyEvent & entry = *m_timer_heap.pop();
                entry.m_wake_time = clock_t::time_point::max();
                entry.m_ready = true;
                this->enqueueReadyLocked(entry, false);
                timer_p = m_timer_heap.top();
            }
        }
        ReadyEvent * entry_p = m_ready_queue.pop();
        if (entry_p) {
            entry_p->m_queued = false;
            entry_p->m_claimed = true;
            ++m_claimed_count;
        }
        return entry_p;
    }
    std::error_code driveClaimed(ReadyEvent & entry) noexcept
    {
        std::unique_lock lock {m_mutex};
        if (not entry.m_claimed) { return std::make_error_code(std::errc::operation_not_permitted); }
        std::error_code ec {};
        if (entry.m_active) {
            const bool stop = this->needsStopLocked(entry);
            if (not stop) { entry.m_ready = false; }
            lock.unlock();
            if (stop) { entry.m_behavior.requestStop(); }
            else { ec = entry.m_behavior.driveOne(); }
            lock.lock();
            if (stop) { entry.m_stop_delivered = true; }
        }
        entry.m_claimed = false;
        --m_claimed_count;
        this->enqueueReadyLocked(entry);
        if (this->isStoppedLocked()) { this->wakeLocked(); }
        return ec;
    }
    void onNotification(ReadyEvent & entry, EventBehaviorSignal signal) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (not entry.m_active) { return; }
        if (signal == EventBehaviorSignal::eReady) {
            entry.m_ready = true;
            this->enqueueReadyLocked(entry);
        } else {
            entry.m_active = false;
            --m_active_count;
            entry.m_wake_time = clock_t::time_point::max();
            m_timer_heap.erase(entry);
            this->wakeLocked();
        }
    }
    void onNotification(ReadyEvent & entry, clock_t::time_point deadline) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (not entry.m_active) { return; }
        if (deadline == clock_t::time_point::max()) {
            entry.m_wake_time = clock_t::time_point::max();
            m_timer_heap.erase(entry);
            return;
        }
        const ReadyEvent * earliest_p = m_timer_heap.top();
        const bool moved_earlier = not earliest_p or deadline < earliest_p->m_wake_time;
        entry.m_wake_time = deadline;
        // create() reserves one timer per entry.
        (void)m_timer_heap.insert_or_update(entry);
        if (moved_earlier) { this->wakeLocked(); }
    }
    static void notify(void * state_p, EventBehaviorHandle::notification_t notification) noexcept
    {
        auto & entry = *static_cast<ReadyEvent *>(state_p);
        std::visit([&entry](auto request) noexcept { entry.m_context_p->onNotification(entry, request); }, notification);
    }
private:
    WakeHandle m_wake_handle;
    BehaviorRegistrations m_behavior_registrations;
    TimerHeap m_timer_heap;
    SourceRegistrations m_source_registrations;
    ReadyQueue m_ready_queue;
    ReadyEventStream m_stream {*this};
    mutable std::mutex m_mutex;
    std::condition_variable m_drain_condition;
    std::size_t m_active_count = 0;
    std::size_t m_claimed_count = 0;
    std::size_t m_next_source_index = 0;
    std::error_code m_start_error {};
    Phase m_phase = Phase::eUncreated;
    bool m_stopping = false;
};

using EventContext = BasicEventContext<>;
using ReadyEventStream = EventContext::ReadyEventStream;
using ReadyEvent = EventContext::ReadyEvent;

template <typename ContextType = EventContext>
StorageRequirements EventContextInfo::getStorageRequirements() const noexcept
{ return ContextType::get_storage_requirements(*this); }

} // namespace lcf::async
