#pragma once

#include <async/config/macros.h>
#include <async/core/declarations/structs.h>
#include <async/core/service/declarations/structs.h>
#include <async/core/notify/NoopNotifier.h>
#include <async/core/notify/declarations/concepts.h>
#include <async/core/details/containers/FixedCapacityList.h>
#include <async/core/details/containers/IndexedHeap.h>
#include <async/core/queue/intrusive/Queue.h>
#include <async/core/error.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <limits>
#include <mutex>
#include <new>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <notify::notifier_c Notifier = notify::NoopNotifier>
class ServiceHost
{
    using Clock = ServiceHandle::clock_t;
    using Notification = ServiceHandle::notification_t;
    enum class HandlingPhase : std::uint8_t { eRegistrationOpen, eRegistrationClosed, eStarting, eEnabled, eStopping };
    struct Entry
    {
        ~Entry() noexcept = default;
        Entry() = delete;
        Entry(ServiceHost & host, ServiceRegistration registration) noexcept :
            m_host_p(&host), m_service(registration.m_service), m_execution(registration.m_execution) {}
        Entry(const Entry &) = delete;
        Entry(Entry &&) = delete;
        Entry & operator=(const Entry &) = delete;
        Entry & operator=(Entry &&) = delete;
    public:
        Entry * getNext() const noexcept { return m_next_p; }
        void setNext(Entry * next_p) noexcept { m_next_p = next_p; }
    public:
        ServiceHost * m_host_p;
        AnyServiceRef m_service;
        Entry * m_next_p = nullptr;
        std::size_t m_heap_index = std::numeric_limits<std::size_t>::max();
        Clock::time_point m_wake_time = Clock::time_point::max();
        ServiceExecution m_execution;
        bool m_active = false;
        bool m_running = false;
        bool m_ready_again = false;
        bool m_stop_requested = false;
    };
    struct WakeEarlier
    {
        bool operator()(const Entry & left, const Entry & right) const noexcept { return left.m_wake_time < right.m_wake_time; }
    };
    struct HeapPosition
    {
        std::size_t & operator()(Entry & entry) const noexcept { return entry.m_heap_index; }
    };
    using Entries = details::FixedCapacityList<Entry>;
    using Timers = details::IndexedHeap<Entry, WakeEarlier, HeapPosition>;
    using ReadyQueue = queue::intrusive::Queue<Entry>;
public:
    static constexpr StorageRequirements get_storage_requirements(std::size_t capacity) noexcept
    {
        return StorageRequirements::for_type<Entry>(capacity) + StorageRequirements::for_type<typename Timers::value_type>(capacity);
    }
public:
    ~ServiceHost() noexcept
    {
        std::unique_lock lock {m_mutex};
        m_wakes_finished.wait(lock, [this] { return m_wakes_in_flight == 0; });
    }
    // notifyOne() wakes the owner. notifyAll() also wakes the workers.
    explicit ServiceHost(Notifier notifier = {}) noexcept(std::is_nothrow_move_constructible_v<Notifier>) :
        m_notifier(std::move(notifier)) {}
    ServiceHost(const ServiceHost &) = delete;
    ServiceHost(ServiceHost &&) = delete;
    ServiceHost & operator=(const ServiceHost &) = delete;
    ServiceHost & operator=(ServiceHost &&) = delete;
public:
    std::error_code create(std::size_t capacity, std::pmr::memory_resource & resource,
        std::span<const ServiceRegistration> registrations = {}) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_created) { return std::make_error_code(std::errc::operation_in_progress); }
        if (registrations.size() > capacity) { return std::make_error_code(std::errc::no_buffer_space); }
        try {
            Entries entries {capacity, {&resource}};
            Timers timers {capacity, {&resource}};
            for (const auto & registration : registrations) {
                if (std::ranges::find(entries, registration.m_service, &Entry::m_service) != entries.end()) {
                    return std::make_error_code(std::errc::invalid_argument);
                }
                entries.emplace_back(*this, registration);
            }
            m_entries = std::move(entries);
            m_timers = std::move(timers);
        } catch (const std::bad_alloc &) { return std::make_error_code(std::errc::not_enough_memory); }
        catch (const std::system_error & exception) { return exception.code(); }
        catch (...) { return errc::unexpected_exception; }
        m_created = true;
        return {};
    }
    std::error_code registerService(AnyServiceRef service) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (not m_created) { return std::make_error_code(std::errc::operation_not_permitted); }
        if (m_phase != HandlingPhase::eRegistrationOpen) { return errc::service_registration_closed; }
        if (std::ranges::find(m_entries, service, &Entry::m_service) != m_entries.end()) {
            return std::make_error_code(std::errc::invalid_argument);
        }
        if (m_entries.size() == m_entries.capacity()) { return std::make_error_code(std::errc::no_buffer_space); }
        m_entries.emplace_back(*this, ServiceRegistration {service});
        return {};
    }
    void closeRegistration() noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_phase == HandlingPhase::eRegistrationOpen) { m_phase = HandlingPhase::eRegistrationClosed; }
    }
    std::error_code enable(SpawnHandle spawn = {}) noexcept
    {
        std::unique_lock lock {m_mutex};
        if (not m_created) { return std::make_error_code(std::errc::operation_not_permitted); }
        if (m_phase == HandlingPhase::eStopping) { return std::make_error_code(std::errc::operation_canceled); }
        if (m_phase == HandlingPhase::eStarting or m_phase == HandlingPhase::eEnabled) { return m_start_ec; }
        m_phase = HandlingPhase::eStarting;
        for (Entry & entry : m_entries) {
            entry.m_active = true;
            ++m_active_count;
            lock.unlock();
            const auto ec = entry.m_service.start(ServiceHandle {&entry, &notify}, spawn);
            lock.lock();
            if (m_phase == HandlingPhase::eStopping) {
                this->stopActiveServices(lock);
                return ec ? ec : std::make_error_code(std::errc::operation_canceled);
            }
            if (ec) { m_start_ec = ec; break; }
        }
        m_phase = HandlingPhase::eEnabled;
        return m_start_ec;
    }
    void requestStop() noexcept
    {
        std::unique_lock lock {m_mutex};
        const auto previous = std::exchange(m_phase, HandlingPhase::eStopping);
        if (previous == HandlingPhase::eEnabled) { this->stopActiveServices(lock); }
    }
    bool isStopped() const noexcept
    {
        const std::lock_guard lock {m_mutex};
        return m_active_count == 0 and m_running_count == 0;
    }
    Clock::time_point getWakeTime() const noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (this->hasReadyServices()) { return Clock::time_point::min(); }
        const Entry * entry_p = m_timers.top();
        return entry_p ? entry_p->m_wake_time : Clock::time_point::max();
    }
    std::error_code driveOne() noexcept
    {
        std::unique_lock lock {m_mutex};
        if (const Entry * timer_p = m_timers.top(); timer_p and timer_p->m_wake_time <= Clock::now()) {
            Entry & entry = *m_timers.pop();
            if (this->queueReady(entry) and this->canWakeWorkers(entry)) { this->wakeDriver(lock, true); }
        }
        auto & first = m_prefer_shared ? m_shared_ready : m_owner_ready;
        auto & second = m_prefer_shared ? m_owner_ready : m_shared_ready;
        Entry * entry_p = this->popReady(first);
        if (not entry_p) { entry_p = this->popReady(second); }
        if (not entry_p) { return errc::no_work; }
        m_prefer_shared = entry_p->m_execution == ServiceExecution::eOwner;
        return this->driveReady(*entry_p, lock);
    }
    std::error_code driveSharedOne() noexcept
    {
        if (not m_shared_work_ready.load(std::memory_order_relaxed)) { return errc::no_work; }
        std::unique_lock lock {m_mutex};
        if (m_phase != HandlingPhase::eEnabled) { return errc::no_work; }
        if (Entry * entry_p = this->popReady(m_shared_ready)) { return this->driveReady(*entry_p, lock); }
        return errc::no_work;
    }
private:
    std::error_code driveReady(Entry & entry, std::unique_lock<std::mutex> & lock) noexcept
    {
        if (not entry.m_active) { return {}; } // Retire a ready entry after its service stops.
        if (m_phase == HandlingPhase::eStopping and not entry.m_stop_requested) {
            this->stopService(entry, lock);
            if (entry.m_active) { (void)this->queueReady(entry); }
            return {};
        }
        entry.m_running = true;
        ++m_running_count;
        lock.unlock();
        const auto ec = entry.m_service.driveOne();
        lock.lock();
        entry.m_running = false;
        --m_running_count;
        const bool needs_stop = m_phase == HandlingPhase::eStopping and not entry.m_stop_requested;
        const bool requeue = std::exchange(entry.m_ready_again, false) or needs_stop;
        if (entry.m_active and requeue and this->queueReady(entry)) {
            this->wakeDriver(lock, this->canWakeWorkers(entry));
        } else if (m_active_count == 0 and m_running_count == 0) {
            this->wakeDriver(lock, false);
        }
        return ec;
    }
    void stopService(Entry & entry, std::unique_lock<std::mutex> & lock) noexcept
    {
        entry.m_stop_requested = true;
        lock.unlock();
        entry.m_service.requestStop();
        lock.lock();
    }
    void stopActiveServices(std::unique_lock<std::mutex> & lock) noexcept
    {
        for (Entry & entry : m_entries) {
            if (entry.m_active and not entry.m_running) { this->stopService(entry, lock); }
        }
    }
    bool hasReadyServices() const noexcept { return not m_owner_ready.isEmpty() or not m_shared_ready.isEmpty(); }
    bool canWakeWorkers(const Entry & entry) const noexcept
    { return entry.m_execution == ServiceExecution::eShared and m_phase == HandlingPhase::eEnabled; }
    Entry * popReady(ReadyQueue & ready) noexcept
    {
        Entry * entry_p = ready.pop();
        if (entry_p and &ready == &m_shared_ready and ready.isEmpty()) {
            m_shared_work_ready.store(false, std::memory_order_relaxed);
        }
        return entry_p;
    }
    bool queueReady(Entry & entry) noexcept
    {
        if (entry.m_running) { entry.m_ready_again = true; return false; }
        if (entry.getNext()) { return false; }
        auto & ready = entry.m_execution == ServiceExecution::eShared ? m_shared_ready : m_owner_ready;
        const bool first_ready = ready.isEmpty();
        ready.pushBack(entry);
        if (first_ready and entry.m_execution == ServiceExecution::eShared) {
            m_shared_work_ready.store(true, std::memory_order_relaxed);
        }
        return first_ready;
    }
    bool applyNotification(Entry & entry, ServiceSignal signal) noexcept
    {
        if (signal == ServiceSignal::eReady) { return this->queueReady(entry); }
        entry.m_active = false;
        m_timers.erase(entry);
        return --m_active_count == 0;
    }
    bool applyNotification(Entry & entry, Clock::time_point deadline) noexcept
    {
        if (deadline == Clock::time_point::max()) { m_timers.erase(entry); return false; }
        const Entry * earliest_p = m_timers.top();
        const bool wake_earlier = not this->hasReadyServices() and (not earliest_p or deadline < earliest_p->m_wake_time);
        entry.m_wake_time = deadline;
        // create() reserves one timer slot per entry; replacement reuses that slot.
        (void)m_timers.insert_or_update(entry);
        return wake_earlier;
    }
    void onNotification(Entry & entry, Clock::duration delay) noexcept
    {
        auto deadline = Clock::time_point::min();
        if (delay > Clock::duration::zero()) {
            constexpr auto latest = Clock::time_point::max() - Clock::duration {1};
            const auto now = Clock::now();
            deadline = now > latest - delay ? latest : now + delay;
        }
        this->onNotification(entry, deadline);
    }
    template <typename Request>
    void onNotification(Entry & entry, Request request) noexcept
    {
        std::unique_lock lock {m_mutex};
        if (not entry.m_active or not this->applyNotification(entry, request)) { return; }
        const bool wake_workers = std::same_as<Request, ServiceSignal> and entry.m_active and this->canWakeWorkers(entry);
        this->wakeDriver(lock, wake_workers);
    }
    void wakeDriver(std::unique_lock<std::mutex> & lock, bool wake_workers) noexcept
    {
        // A final stop may let the driver exit while the notification is still running.
        ++m_wakes_in_flight;
        lock.unlock();
        if (wake_workers) { m_notifier.notifyAll(); }
        else { m_notifier.notifyOne(); }
        lock.lock();
        if (--m_wakes_in_flight == 0) { m_wakes_finished.notify_one(); }
    }
    static void notify(void * state_p, Notification notification) noexcept
    {
        auto & entry = *static_cast<Entry *>(state_p);
        std::visit([&entry](auto request) { entry.m_host_p->onNotification(entry, request); }, notification);
    }
private:
    Notifier m_notifier;
    Entries m_entries;
    Timers m_timers;
    ReadyQueue m_owner_ready;
    ReadyQueue m_shared_ready;
    std::atomic<bool> m_shared_work_ready {false};
    mutable std::mutex m_mutex;
    std::condition_variable m_wakes_finished;
    std::size_t m_wakes_in_flight = 0;
    std::size_t m_active_count = 0;
    std::size_t m_running_count = 0;
    std::error_code m_start_ec;
    bool m_created = false;
    bool m_prefer_shared = false;
    HandlingPhase m_phase = HandlingPhase::eRegistrationOpen;
};

} // namespace lcf::async
