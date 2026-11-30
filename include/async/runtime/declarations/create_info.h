#pragma once

#include <async/config/macros.h>
#include <async/core/wake/AnyWakeableRef.h>
#include <async/runtime/declarations/structs.h>
#include <async/runtime/declarations/tokens.h>
#include <async/runtime/scheduling/declarations/enums.h>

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

class RuntimeContextInfo
{
    inline static constexpr std::uint32_t k_unbound_domain_id = 0;
    inline static std::atomic<std::uint32_t> s_next_domain_id {k_unbound_domain_id + 1};
public:
    ~RuntimeContextInfo() noexcept = default;
    RuntimeContextInfo() noexcept = default;
    explicit RuntimeContextInfo(std::pmr::memory_resource & configuration_resource) noexcept :
        m_targets(&configuration_resource), m_priorities(&configuration_resource) {}
    RuntimeContextInfo(const RuntimeContextInfo &) = delete;
    RuntimeContextInfo(RuntimeContextInfo && other) noexcept :
        m_domain_id(std::exchange(other.m_domain_id, k_unbound_domain_id)),
        m_worker_count(other.m_worker_count), m_dispatcher_count(other.m_dispatcher_count),
        m_targets(std::move(other.m_targets)), m_priorities(std::move(other.m_priorities)),
        m_shared_priority(other.m_shared_priority),
        m_runtime_resource_p(other.m_runtime_resource_p), m_worker_resource_p(other.m_worker_resource_p),
        m_wake_target(other.m_wake_target) {}
    RuntimeContextInfo & operator=(const RuntimeContextInfo &) = delete;
    RuntimeContextInfo & operator=(RuntimeContextInfo &&) = delete;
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
    RuntimeContextInfo & setWorkerCount(std::uint32_t count) noexcept { m_worker_count = count; return *this; }
    RuntimeContextInfo & setDispatcherCount(std::uint32_t count) noexcept { m_dispatcher_count = count; return *this; }
    RuntimeContextInfo & setSharedPortPriority(Priority priority) noexcept { m_shared_priority = priority; return *this; }
    RuntimeContextInfo & setMemoryResources(std::pmr::memory_resource & runtime, std::pmr::memory_resource & workers) noexcept
    { m_runtime_resource_p = std::addressof(runtime); m_worker_resource_p = std::addressof(workers); return *this; }
    RuntimeContextInfo & setWakeTarget(AnyWakeableRef wake_target) noexcept { m_wake_target = wake_target; return *this; }
    template <wakeable_c Target>
    requires (not std::same_as<std::remove_cv_t<Target>, AnyWakeableRef>) and (not std::is_const_v<Target>)
    RuntimeContextInfo & setWakeTarget(Target & wake_target) noexcept { return this->setWakeTarget(AnyWakeableRef {wake_target}); }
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
    AnyWakeableRef getWakeTarget() const noexcept { return m_wake_target; }
private:
    static std::uint32_t next_domain_id() noexcept
    {
        std::uint32_t id;
        do { id = s_next_domain_id.fetch_add(1, std::memory_order_relaxed); } while (id == k_unbound_domain_id);
        return id;
    }
    SchedulerToken nextSchedulerToken() const
    {
        if (m_domain_id == k_unbound_domain_id) { throw std::logic_error("RuntimeContextInfo has been moved from"); }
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
    AnyWakeableRef m_wake_target {};
};

} // namespace lcf::async
