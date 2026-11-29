#pragma once

#include <async/config/macros.h>
#include <async/core/driver/declarations/concepts.h>
#include <async/runtime/AnyEventBehaviorRef.h>
#include <async/runtime/declarations/structs.h>
#include <async/runtime/declarations/tokens.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

LCF_ASYNC_EXPORT
namespace lcf::async {

class EventContextInfo
{
public:
    ~EventContextInfo() noexcept = default;
    EventContextInfo() noexcept = default;
    explicit EventContextInfo(std::pmr::memory_resource & configuration_resource) noexcept :
        m_behavior_refs(&configuration_resource), m_source_registrations(&configuration_resource) {}
    EventContextInfo(const EventContextInfo &) = default;
    EventContextInfo(EventContextInfo &&) noexcept = default;
    EventContextInfo & operator=(const EventContextInfo &) = default;
    EventContextInfo & operator=(EventContextInfo &&) = default;
public:
    EventContextInfo & addBehavior(AnyEventBehaviorRef behavior_ref)
    {
        if (std::ranges::find(m_behavior_refs, behavior_ref) != m_behavior_refs.end()) {
            throw std::invalid_argument("Event behavior already registered");
        }
        m_behavior_refs.push_back(behavior_ref);
        return *this;
    }
    template <event_behavior_c Behavior>
    EventContextInfo & addBehavior(Behavior & behavior) { return this->addBehavior(AnyEventBehaviorRef {behavior}); }
    template <driver_c Source>
    EventContextInfo & addSource(Source & source)
    {
        auto * const source_p = std::addressof(source);
        if (std::ranges::find(m_source_registrations, source_p, &EventSourceRegistration::m_source_p) != m_source_registrations.end()) {
            throw std::invalid_argument("Event source already registered");
        }
        m_source_registrations.push_back({source_p, [](void * state_p) noexcept { return static_cast<Source *>(state_p)->driveOne(); }});
        return *this;
    }
    EventContextInfo & setMemoryResource(std::pmr::memory_resource & resource) noexcept
    { m_memory_resource_p = std::addressof(resource); return *this; }
public:
    template <typename ContextType>
    StorageRequirements getStorageRequirements() const noexcept;
    std::span<const AnyEventBehaviorRef> getBehaviors() const noexcept { return m_behavior_refs; }
    std::span<const EventSourceRegistration> getSources() const noexcept { return m_source_registrations; }
    std::pmr::memory_resource & getMemoryResource() const noexcept { return *m_memory_resource_p; }
private:
    std::pmr::vector<AnyEventBehaviorRef> m_behavior_refs;
    std::pmr::vector<EventSourceRegistration> m_source_registrations;
    std::pmr::memory_resource * m_memory_resource_p = std::pmr::null_memory_resource();
};

class OperationContextInfo
{
    inline static constexpr std::uint32_t k_unbound_domain_id = 0;
    inline static std::atomic<std::uint32_t> s_next_domain_id {k_unbound_domain_id + 1};
public:
    ~OperationContextInfo() noexcept = default;
    OperationContextInfo() noexcept = default;
    explicit OperationContextInfo(std::pmr::memory_resource & configuration_resource) noexcept :
        m_targets(&configuration_resource), m_priorities(&configuration_resource) {}
    OperationContextInfo(const OperationContextInfo &) = delete;
    OperationContextInfo(OperationContextInfo && other) noexcept :
        m_domain_id(std::exchange(other.m_domain_id, k_unbound_domain_id)),
        m_worker_count(other.m_worker_count), m_dispatcher_count(other.m_dispatcher_count),
        m_targets(std::move(other.m_targets)), m_priorities(std::move(other.m_priorities)),
        m_shared_priority(other.m_shared_priority),
        m_runtime_resource_p(other.m_runtime_resource_p), m_worker_resource_p(other.m_worker_resource_p),
        m_operation_resource_p(other.m_operation_resource_p) {}
    OperationContextInfo & operator=(const OperationContextInfo &) = delete;
    OperationContextInfo & operator=(OperationContextInfo &&) = delete;
public:
    SchedulerToken addSharedScheduler()
    {
        const auto scheduler_token = this->nextSchedulerToken();
        m_targets.push_back({.m_is_shared = true, .m_port_index = 0});
        return scheduler_token;
    }
    PortToken addPort(Priority priority = Priority::eNormal)
    {
        const auto scheduler_token = this->nextSchedulerToken();
        const auto port = static_cast<std::uint32_t>(m_priorities.size());
        m_priorities.push_back(priority);
        try { m_targets.push_back({.m_is_shared = false, .m_port_index = port}); }
        catch (...) { m_priorities.pop_back(); throw; }
        return PortToken {port, scheduler_token};
    }
    OperationContextInfo & setWorkerCount(std::uint32_t count) noexcept { m_worker_count = count; return *this; }
    OperationContextInfo & setDispatcherCount(std::uint32_t count) noexcept { m_dispatcher_count = count; return *this; }
    OperationContextInfo & setSharedPortPriority(Priority priority) noexcept { m_shared_priority = priority; return *this; }
    OperationContextInfo & setMemoryResources(std::pmr::memory_resource & runtime, std::pmr::memory_resource & workers) noexcept
    { m_runtime_resource_p = std::addressof(runtime); m_worker_resource_p = std::addressof(workers); return *this; }
    OperationContextInfo & setOperationMemoryResource(std::pmr::memory_resource & resource) noexcept
    { m_operation_resource_p = std::addressof(resource); return *this; }
public:
    template <typename ContextType>
    ContextStorageRequirements getStorageRequirements() const noexcept;
    bool isValid() const noexcept { return m_domain_id != k_unbound_domain_id and m_dispatcher_count > 0; }
    std::uint32_t getDomainId() const noexcept { return m_domain_id; }
    std::uint32_t getWorkerCount() const noexcept { return m_worker_count; }
    std::uint32_t getDispatcherCount() const noexcept { return m_dispatcher_count; }
    std::span<const SchedulerTargetBinding> getTargets() const noexcept { return m_targets; }
    std::span<const Priority> getPortPriorities() const noexcept { return m_priorities; }
    Priority getSharedPortPriority() const noexcept { return m_shared_priority; }
    std::pmr::memory_resource & getRuntimeMemoryResource() const noexcept { return *m_runtime_resource_p; }
    std::pmr::memory_resource & getWorkerMemoryResource() const noexcept { return *m_worker_resource_p; }
    std::pmr::memory_resource & getOperationMemoryResource() const noexcept { return *m_operation_resource_p; }
private:
    static std::uint32_t next_domain_id() noexcept
    {
        std::uint32_t id;
        do { id = s_next_domain_id.fetch_add(1, std::memory_order_relaxed); } while (id == k_unbound_domain_id);
        return id;
    }
    SchedulerToken nextSchedulerToken() const
    {
        if (m_domain_id == k_unbound_domain_id) { throw std::logic_error("OperationContextInfo has been moved from"); }
        return SchedulerToken {m_domain_id, static_cast<std::uint32_t>(m_targets.size())};
    }
private:
    std::uint32_t m_domain_id = next_domain_id();
    std::uint32_t m_worker_count = 0;
    std::uint32_t m_dispatcher_count = 1;
    std::pmr::vector<SchedulerTargetBinding> m_targets;
    std::pmr::vector<Priority> m_priorities;
    Priority m_shared_priority = Priority::eNormal;
    std::pmr::memory_resource * m_runtime_resource_p = std::pmr::null_memory_resource();
    std::pmr::memory_resource * m_worker_resource_p = std::pmr::null_memory_resource();
    std::pmr::memory_resource * m_operation_resource_p = std::pmr::new_delete_resource();
};

} // namespace lcf::async
