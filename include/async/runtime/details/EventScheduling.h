#pragma once

#include <async/core/notify/AnyWakeableRef.h>
#include <async/runtime/declarations/concepts.h>
#include <async/runtime/declarations/structs.h>
#include <async/runtime/details/AnyEventBehaviorRef.h>
#include <async/runtime/details/EventSourceRegistration.h>
#include <async/runtime/details/containers/FixedCapacityList.h>
#include <async/runtime/details/error_handling.h>
#include <async/runtime/handle/EventBehaviorHandle.h>
#include <async/runtime/handle/OperationSpawnHandle.h>

#include <algorithm>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <span>
#include <utility>
#include <variant>

namespace lcf::async::details {

class BehaviorEntry
{
    enum StateFlags : std::uint8_t
    {
        eActive = 1u << 0,
        eClaimed = 1u << 1,
        eQueued = 1u << 2,
        eReady = 1u << 3,
        eStopDelivered = 1u << 4,
    };
public:
    using clock_t = EventBehaviorHandle::clock_t;
public:
    ~BehaviorEntry() noexcept = default;
    BehaviorEntry() = delete;
    BehaviorEntry(void * owner_p, AnyEventBehaviorRef behavior, std::size_t heap_index) noexcept :
        m_owner_p(owner_p), m_behavior(behavior), m_heap_index(heap_index) {}
    BehaviorEntry(const BehaviorEntry &) = delete;
    BehaviorEntry(BehaviorEntry &&) = delete;
    BehaviorEntry & operator=(const BehaviorEntry &) = delete;
    BehaviorEntry & operator=(BehaviorEntry &&) = delete;
public:
    BehaviorEntry * getNext() const noexcept { return m_next_p; }
    void setNext(BehaviorEntry * next_p) noexcept { m_next_p = next_p; }
    void * getOwner() const noexcept { return m_owner_p; }
    AnyEventBehaviorRef & getBehavior() noexcept { return m_behavior; }
    std::size_t & getHeapIndex() noexcept { return m_heap_index; }
    clock_t::time_point getWakeTime() const noexcept { return m_wake_time; }
    void setWakeTime(clock_t::time_point deadline) noexcept { m_wake_time = deadline; }
    void clearWakeTime() noexcept { m_wake_time = clock_t::time_point::max(); }

    bool isActive() const noexcept { return (m_state_flags & eActive) != 0; }
    bool needsStop(bool stopping) const noexcept { return stopping and not (m_state_flags & eStopDelivered); }
    bool canEnqueue(bool stopping) const noexcept
    {
        return (m_state_flags & (eActive | eClaimed | eQueued)) == eActive
            and ((m_state_flags & eReady) or this->needsStop(stopping));
    }
    void activate() noexcept { m_state_flags |= eActive; }
    void deactivate() noexcept { m_state_flags &= ~eActive; this->clearWakeTime(); }
    void markReady() noexcept { m_state_flags |= eReady; }
    void markQueued() noexcept { m_state_flags |= eQueued; }
    void clearQueued() noexcept { m_state_flags &= ~eQueued; }
    bool claim(bool stopping) noexcept
    {
        m_state_flags |= eClaimed;
        const bool stop = this->needsStop(stopping);
        if (not stop) { m_state_flags &= ~eReady; }
        return stop;
    }
    void finishClaim(bool stop) noexcept
    {
        if (stop) { m_state_flags |= eStopDelivered; }
        m_state_flags &= ~eClaimed;
    }
private:
    void * m_owner_p;
    AnyEventBehaviorRef m_behavior;
    BehaviorEntry * m_next_p = nullptr;
    std::size_t m_heap_index;
    clock_t::time_point m_wake_time = clock_t::time_point::max();
    std::uint8_t m_state_flags = 0;
};

template <
    template <typename> typename ReadyQueue,
    template <typename, typename, typename> typename TimerHeap>
class EventScheduling
{
    struct WakeEarlier
    {
        bool operator()(const BehaviorEntry & left, const BehaviorEntry & right) const noexcept
        { return left.getWakeTime() < right.getWakeTime(); }
    };
    struct HeapPosition
    {
        std::size_t & operator()(BehaviorEntry & entry) const noexcept { return entry.getHeapIndex(); }
    };
    using BehaviorRegistrations = FixedCapacityList<BehaviorEntry>;
    using EventTimerHeap = TimerHeap<BehaviorEntry, WakeEarlier, HeapPosition>;
    using EventReadyQueue = ReadyQueue<BehaviorEntry>;
    using SourceRegistrations = FixedCapacityList<EventSourceRegistration>;
    static_assert(event_timer_heap_c<EventTimerHeap, BehaviorEntry>);
    static_assert(event_ready_queue_c<EventReadyQueue, BehaviorEntry>);
    enum class Phase : std::uint8_t { eUncreated, eCreated, eStarting, eStarted };
    enum StateFlags : std::uint8_t
    {
        eStopping = 1u << 0,
        eWakePending = 1u << 1,
    };
public:
    using clock_t = BehaviorEntry::clock_t;
public:
    static StorageRequirements get_storage_requirements(std::size_t behavior_count, std::size_t source_count) noexcept
    {
        return StorageRequirements::for_type<BehaviorEntry>(behavior_count)
            + EventTimerHeap::get_storage_requirements(behavior_count)
            + StorageRequirements::for_type<EventSourceRegistration>(source_count);
    }
public:
    ~EventScheduling() noexcept = default;
    EventScheduling() noexcept = default;
    EventScheduling(const EventScheduling &) = delete;
    EventScheduling(EventScheduling &&) = delete;
    EventScheduling & operator=(const EventScheduling &) = delete;
    EventScheduling & operator=(EventScheduling &&) = delete;
public:
    std::error_code create(std::span<const AnyEventBehaviorRef> behavior_refs, std::span<const EventSourceRegistration> sources,
        std::pmr::memory_resource & resource, notify::AnyWakeableRef wake_target, OperationSpawnHandle spawn_handle) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_phase != Phase::eUncreated) { return std::make_error_code(std::errc::operation_in_progress); }
        const auto ec = try_to_expected([&] {
            auto * const resource_p = std::addressof(resource);
            BehaviorRegistrations behavior_registrations {behavior_refs.size(), {resource_p}};
            EventTimerHeap timer_heap {behavior_refs.size(), {resource_p}};
            SourceRegistrations source_registrations {sources.size(), {resource_p}};
            for (const auto & behavior_ref : behavior_refs) {
                behavior_registrations.emplace_back(this, behavior_ref, EventTimerHeap::npos);
            }
            for (const auto & source_registration : sources) { source_registrations.emplace_back(source_registration); }
            m_behavior_registrations = std::move(behavior_registrations);
            m_timer_heap = std::move(timer_heap);
            m_source_registrations = std::move(source_registrations);
        }).error_or(std::error_code {});
        if (ec) { return ec; }
        m_wake_target = wake_target;
        m_spawn_handle = spawn_handle;
        m_phase = Phase::eCreated;
        return {};
    }
    std::error_code start() noexcept
    {
        std::unique_lock lock {m_mutex};
        if (m_phase == Phase::eUncreated) { return std::make_error_code(std::errc::operation_not_permitted); }
        if (m_state_flags & eStopping) { return std::make_error_code(std::errc::operation_canceled); }
        if (m_phase == Phase::eStarting) { return std::make_error_code(std::errc::operation_in_progress); }
        if (m_phase == Phase::eStarted) { return m_start_error; }
        m_phase = Phase::eStarting;
        for (BehaviorEntry & entry : m_behavior_registrations) {
            entry.activate();
            ++m_active_count;
            const EventBehaviorHandle handle = make_behavior_handle(entry);
            lock.unlock();
            const auto ec = entry.getBehavior().start(handle);
            lock.lock();
            if (ec) { m_start_error = ec; m_state_flags |= eStopping; }
            if (m_state_flags & eStopping) { break; }
        }
        m_phase = Phase::eStarted;
        if (m_state_flags & eStopping) { this->queueStopsLocked(); }
        this->wakeLocked();
        return m_start_error;
    }
    void requestStop() noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_phase == Phase::eUncreated or (m_state_flags & eStopping)) { return; }
        m_state_flags |= eStopping;
        if (m_phase == Phase::eStarted) { this->queueStopsLocked(); }
        this->wakeLocked();
    }
    std::error_code drain() noexcept
    {
        this->requestStop();
        std::error_code first_error {};
        while (true) {
            const auto report = this->driveOne();
            if (not report.isIdle()) {
                if (not first_error and report.isFailed()) { first_error = report.getErrorCode(); }
                continue;
            }
            std::unique_lock lock {m_mutex};
            if (this->isStoppedLocked() and m_ready_queue.isEmpty()) {
                return m_start_error ? m_start_error : first_error;
            }
            const auto deadline = this->getWakeTimeLocked();
            m_state_flags &= ~eWakePending;
            if (deadline == clock_t::time_point::max()) {
                m_wake_condition.wait(lock, [this] { return (m_state_flags & eWakePending) or this->isStoppedLocked(); });
            } else if (deadline > clock_t::now()) {
                m_wake_condition.wait_until(lock, deadline, [this] { return (m_state_flags & eWakePending) or this->isStoppedLocked(); });
            }
        }
    }
    bool isIdle() const noexcept { const std::lock_guard lock {m_mutex}; return this->isIdleLocked(); }
    bool isStopped() const noexcept { const std::lock_guard lock {m_mutex}; return this->isStoppedLocked(); }
    bool isStopRequested() const noexcept { const std::lock_guard lock {m_mutex}; return (m_state_flags & eStopping) != 0; }
    bool canWait() const noexcept
    {
        const std::lock_guard lock {m_mutex};
        const auto wake_time = this->getWakeTimeLocked();
        return wake_time == clock_t::time_point::max() or wake_time > clock_t::now();
    }
    StepReport driveOne() noexcept
    {
        std::unique_lock lock {m_mutex};
        if (m_phase != Phase::eStarted) { return {}; }
        this->promoteDueTimersLocked();
        BehaviorEntry * entry_p = nullptr;
        while (BehaviorEntry * candidate_p = m_ready_queue.pop()) {
            candidate_p->clearQueued();
            if (candidate_p->isActive()) { entry_p = candidate_p; break; }
        }
        if (not entry_p) { return {}; }
        ++m_claimed_count;
        const bool stop = entry_p->claim((m_state_flags & eStopping) != 0);
        const EventBehaviorHandle handle = make_behavior_handle(*entry_p);
        const OperationSpawnHandle spawn_handle = m_spawn_handle;
        lock.unlock();
        StepReport report {};
        if (stop) {
            entry_p->getBehavior().requestStop(handle);
            report = StepReport::make_from_succeeded();
        } else {
            report = entry_p->getBehavior().driveOne(handle, spawn_handle);
        }
        lock.lock();
        entry_p->finishClaim(stop);
        --m_claimed_count;
        this->enqueueReadyLocked(*entry_p);
        if (this->isIdleLocked()) { this->wakeLocked(); }
        return report;
    }
    StepReport pollOneSource() noexcept
    {
        std::unique_lock lock {m_mutex};
        if (m_phase != Phase::eStarted or m_source_registrations.empty()) { return {}; }
        const auto source_registration = m_source_registrations[m_next_source_index];
        m_next_source_index = (m_next_source_index + 1) % m_source_registrations.size();
        if (source_registration.m_behavior_index != EventSourceRegistration::k_unbound_behavior) {
            const EventBehaviorHandle handle = make_behavior_handle(m_behavior_registrations[source_registration.m_behavior_index]);
            lock.unlock();
            return source_registration.driveOne(&handle);
        }
        lock.unlock();
        return source_registration.driveOne();
    }
    std::error_code waitUntil(clock_t::time_point deadline) noexcept
    {
        std::unique_lock lock {m_mutex};
        const auto wake_time = std::min(deadline, this->getWakeTimeLocked());
        if (wake_time == clock_t::time_point::min()) { return {}; }
        if (m_state_flags & eWakePending) { m_state_flags &= ~eWakePending; return {}; }
        if (wake_time == clock_t::time_point::max()) {
            m_wake_condition.wait(lock, [this] { return (m_state_flags & eWakePending) != 0; });
        } else if (wake_time > clock_t::now()) {
            m_wake_condition.wait_until(lock, wake_time, [this] { return (m_state_flags & eWakePending) != 0; });
        }
        m_state_flags &= ~eWakePending;
        return {};
    }
    void wake() noexcept { const std::lock_guard lock {m_mutex}; this->wakeLocked(); }
    clock_t::time_point getWakeTime() const noexcept { const std::lock_guard lock {m_mutex}; return this->getWakeTimeLocked(); }
private:
    static EventBehaviorHandle make_behavior_handle(BehaviorEntry & entry) noexcept { return {&entry, &notify}; }
    bool isIdleLocked() const noexcept { return m_phase != Phase::eStarting and m_active_count == 0 and m_claimed_count == 0; }
    bool isStoppedLocked() const noexcept
    { return m_phase == Phase::eUncreated or ((m_state_flags & eStopping) and this->isIdleLocked()); }
    clock_t::time_point getWakeTimeLocked() const noexcept
    {
        if (m_phase != Phase::eStarted) { return clock_t::time_point::max(); }
        if (not m_ready_queue.isEmpty()) { return clock_t::time_point::min(); }
        const BehaviorEntry * timer_p = m_timer_heap.top();
        return timer_p ? timer_p->getWakeTime() : clock_t::time_point::max();
    }
    void wakeLocked() noexcept
    {
        m_state_flags |= eWakePending;
        m_wake_condition.notify_all();
        m_wake_target.wake();
    }
    void enqueueReadyLocked(BehaviorEntry & entry, bool notify_wake = true) noexcept
    {
        if (not entry.canEnqueue((m_state_flags & eStopping) != 0)) { return; }
        const bool was_empty = m_ready_queue.isEmpty();
        m_ready_queue.pushBack(entry);
        entry.markQueued();
        if (notify_wake and was_empty) { this->wakeLocked(); }
    }
    void queueStopsLocked() noexcept { for (BehaviorEntry & entry : m_behavior_registrations) { this->enqueueReadyLocked(entry); } }
    void promoteDueTimersLocked() noexcept
    {
        if (const BehaviorEntry * timer_p = m_timer_heap.top()) {
            const auto now = clock_t::now();
            while (timer_p and timer_p->getWakeTime() <= now) {
                BehaviorEntry & entry = *m_timer_heap.pop();
                entry.clearWakeTime();
                entry.markReady();
                this->enqueueReadyLocked(entry, false);
                timer_p = m_timer_heap.top();
            }
        }
    }
    void onNotification(BehaviorEntry & entry, EventBehaviorSignal signal) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (not entry.isActive()) { return; }
        if (signal == EventBehaviorSignal::eReady) {
            entry.markReady();
            this->enqueueReadyLocked(entry);
        } else {
            entry.deactivate();
            --m_active_count;
            m_timer_heap.erase(entry);
            this->wakeLocked();
        }
    }
    void onNotification(BehaviorEntry & entry, clock_t::time_point deadline) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (not entry.isActive()) { return; }
        if (deadline == clock_t::time_point::max()) {
            entry.clearWakeTime();
            m_timer_heap.erase(entry);
            return;
        }
        const BehaviorEntry * earliest_p = m_timer_heap.top();
        const bool moved_earlier = not earliest_p or deadline < earliest_p->getWakeTime();
        entry.setWakeTime(deadline);
        // create() reserves one timer slot per behavior entry.
        (void)m_timer_heap.insert_or_update(entry);
        if (moved_earlier) { this->wakeLocked(); }
    }
    void onNotification(BehaviorEntry & entry, clock_t::duration delay) noexcept
    {
        auto deadline = clock_t::time_point::min();
        if (delay > clock_t::duration::zero()) {
            // time_point::max() cancels the timer, so clamp overflow one tick earlier.
            constexpr auto latest = clock_t::time_point::max() - clock_t::duration {1};
            const auto now = clock_t::now();
            deadline = now > latest - delay ? latest : now + delay;
        }
        this->onNotification(entry, deadline);
    }
    static void notify(void * state_p, EventBehaviorHandle::notification_t notification) noexcept
    {
        auto & entry = *static_cast<BehaviorEntry *>(state_p);
        auto & scheduling = *static_cast<EventScheduling *>(entry.getOwner());
        std::visit([&scheduling, &entry](auto request) noexcept { scheduling.onNotification(entry, request); }, notification);
    }
private:
    notify::AnyWakeableRef m_wake_target;
    OperationSpawnHandle m_spawn_handle;
    BehaviorRegistrations m_behavior_registrations;
    EventTimerHeap m_timer_heap;
    SourceRegistrations m_source_registrations;
    EventReadyQueue m_ready_queue;
    mutable std::mutex m_mutex;
    std::condition_variable m_wake_condition;
    std::size_t m_active_count = 0;
    std::size_t m_claimed_count = 0;
    std::size_t m_next_source_index = 0;
    std::error_code m_start_error {};
    Phase m_phase = Phase::eUncreated;
    std::uint8_t m_state_flags = 0;
};

} // namespace lcf::async::details
