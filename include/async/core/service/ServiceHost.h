#pragma once

#include <async/config/macros.h>
#include <async/core/declarations/structs.h>
#include <async/core/service/AnyServiceRef.h>
#include <async/core/service/declarations/enums.h>
#include <async/core/notify/declarations/concepts.h>
#include <async/core/details/containers/FixedCapacityList.h>
#include <async/core/details/containers/IndexedHeap.h>
#include <async/core/queue/intrusive/Queue.h>
#include <async/core/error.h>

#include <condition_variable>
#include <cstdint>
#include <limits>
#include <mutex>
#include <new>
#include <utility>
#include <variant>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <notify::event_pump_c EventPump>
class ServiceHost
{
    using Clock = ServiceHandle::clock_t;
    using Notification = ServiceHandle::notification_t;
    enum class HandlingPhase : std::uint8_t { eRegistrationOpen, eRegistrationClosed, eStarting, eEnabled, eStopping };
    struct Entry
    {
        ~Entry() noexcept = default;
        Entry() = delete;
        Entry(ServiceHost & host, AnyServiceRef service) noexcept : m_host_p(&host), m_service(service) {}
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
        bool m_active = false;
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
    ServiceHost() = delete;
    explicit ServiceHost(EventPump & event_pump) noexcept : m_event_pump_p(&event_pump) {}
    ServiceHost(const ServiceHost &) = delete;
    ServiceHost(ServiceHost &&) = delete;
    ServiceHost & operator=(const ServiceHost &) = delete;
    ServiceHost & operator=(ServiceHost &&) = delete;
public:
    std::error_code create(std::size_t capacity, std::pmr::memory_resource & resource) noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_created) { return std::make_error_code(std::errc::operation_in_progress); }
        try {
            Entries entries {capacity, {&resource}};
            Timers timers {capacity, {&resource}};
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
        if (m_entries.size() == m_entries.capacity()) { return std::make_error_code(std::errc::no_buffer_space); }
        m_entries.emplace_back(*this, service);
        return {};
    }
    void closeRegistration() noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (m_phase == HandlingPhase::eRegistrationOpen) { m_phase = HandlingPhase::eRegistrationClosed; }
    }
    std::error_code enable() noexcept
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
            const auto ec = entry.m_service.start(ServiceHandle {&entry, &notify});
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
    bool isStopped() const noexcept { const std::lock_guard lock {m_mutex}; return m_active_count == 0; }
    Clock::time_point getWakeTime() const noexcept
    {
        const std::lock_guard lock {m_mutex};
        if (not m_ready_services.isEmpty()) { return Clock::time_point::min(); }
        const Entry * entry_p = m_timers.top();
        return entry_p ? entry_p->m_wake_time : Clock::time_point::max();
    }
    std::error_code driveOne() noexcept
    {
        Entry * entry_p = nullptr;
        {
            const std::lock_guard lock {m_mutex};
            if (const Entry * timer_p = m_timers.top(); timer_p and timer_p->m_wake_time <= Clock::now()) {
                this->queueReady(*m_timers.pop());
            }
            entry_p = m_ready_services.pop();
            if (not entry_p) { return errc::no_work; }
            if (not entry_p->m_active) { return {}; } // Retired a queued activation after its service stopped.
        }
        return entry_p->m_service.driveOne();
    }
private:
    void stopActiveServices(std::unique_lock<std::mutex> & lock) noexcept
    {
        for (Entry & entry : m_entries) {
            if (not entry.m_active) { continue; }
            lock.unlock();
            entry.m_service.requestStop();
            lock.lock();
        }
    }
    bool queueReady(Entry & entry) noexcept
    {
        if (entry.getNext()) { return false; }
        const bool first_ready = m_ready_services.isEmpty();
        m_ready_services.pushBack(entry);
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
        const bool wake_earlier = m_ready_services.isEmpty() and (not earliest_p or deadline < earliest_p->m_wake_time);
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
        // A final stop may let the driver exit while this thread is still waking its event pump.
        ++m_wakes_in_flight;
        lock.unlock();
        m_event_pump_p->wake();
        lock.lock();
        if (--m_wakes_in_flight == 0) { m_wakes_finished.notify_one(); }
    }
    static void notify(void * state_p, Notification notification) noexcept
    {
        auto & entry = *static_cast<Entry *>(state_p);
        std::visit([&entry](auto request) { entry.m_host_p->onNotification(entry, request); }, notification);
    }
private:
    EventPump * m_event_pump_p;
    Entries m_entries;
    Timers m_timers;
    ReadyQueue m_ready_services;
    mutable std::mutex m_mutex;
    std::condition_variable m_wakes_finished;
    std::size_t m_wakes_in_flight = 0;
    std::size_t m_active_count = 0;
    std::error_code m_start_ec;
    bool m_created = false;
    HandlingPhase m_phase = HandlingPhase::eRegistrationOpen;
};

} // namespace lcf::async
