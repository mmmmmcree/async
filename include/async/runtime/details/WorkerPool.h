#pragma once

#include <async/core/worker/BasicWorker.h>
#include <async/runtime/declarations/structs.h>
#include <async/runtime/details/containers/FixedCapacityList.h>

namespace lcf::async::details {

template <work_executor_c Executor, worker_coordinator_c Coordinator, join_handle_c ThreadHandle>
requires requires(Coordinator & coordinator) { { coordinator.requestStop() } noexcept -> std::same_as<void>; }
class WorkerPool
{
    using Worker = BasicWorker<Executor, Coordinator, ThreadHandle>;
public:
    static constexpr StorageRequirements get_storage_requirements(std::size_t count) noexcept
    { return StorageRequirements::for_type<Worker>(count); }
public:
    ~WorkerPool() noexcept = default;
    WorkerPool() = delete;
    template <typename Factory>
    requires std::invocable<Factory &, std::size_t>
        and std::constructible_from<Executor, std::invoke_result_t<Factory &, std::size_t>>
    WorkerPool(std::size_t count, Coordinator & coordinator, std::pmr::memory_resource & resource, Factory && make_executor) :
        m_workers(count, {&resource}), m_coordinator_p(std::addressof(coordinator))
    {
        for (std::size_t index = 0; index < count; ++index) { m_workers.emplace_back(make_executor(index), coordinator); }
    }
    WorkerPool(const WorkerPool &) = delete;
    WorkerPool(WorkerPool &&) = delete;
    WorkerPool & operator=(const WorkerPool &) = delete;
    WorkerPool & operator=(WorkerPool &&) = delete;
public:
    template <thread_launcher_c<ThreadHandle> Launcher>
    std::error_code start(Launcher & launcher) noexcept
    {
        for (Worker & worker : m_workers) {
            if (const auto ec = worker.start(launcher)) {
                m_coordinator_p->requestStop();
                this->join();
                return ec;
            }
        }
        return {};
    }
    void join() noexcept { for (Worker & worker : m_workers) { worker.join(); } }
    bool isEmpty() const noexcept { return m_workers.empty(); }
private:
    FixedCapacityList<Worker> m_workers;
    Coordinator * m_coordinator_p;
};

} // namespace lcf::async::details
