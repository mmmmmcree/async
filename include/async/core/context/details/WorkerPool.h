#pragma once

#include <async/core/declarations/structs.h>
#include <async/core/details/containers/FixedCapacityList.h>
#include <async/core/worker/BasicWorker.h>

namespace lcf::async::details {

template <work_executor_c Executor, worker_coordinator_c Coordinator, join_handle_c ThreadHandle>
requires requires(Coordinator & coordinator) {
    { coordinator.requestStop() } noexcept -> std::same_as<void>;
}
class WorkerPool
{
    using Worker = BasicWorker<Executor, Coordinator, ThreadHandle>;
    using WorkerList = FixedCapacityList<Worker>;
public:
    static constexpr StorageRequirements get_storage_requirements(std::size_t count) noexcept
    { return StorageRequirements::for_type<Worker>(count); }
public:
    ~WorkerPool() noexcept { this->join(); }
    WorkerPool() noexcept = default;
    WorkerPool(const WorkerPool &) = delete;
    WorkerPool(WorkerPool &&) = delete;
    WorkerPool & operator=(const WorkerPool &) = delete;
    WorkerPool & operator=(WorkerPool &&) = delete;
public:
    template <typename Factory>
    void prepare(std::size_t count, Coordinator & coordinator, std::pmr::memory_resource & resource, Factory make_executor)
    {
        m_workers = {count, {&resource}};
        for (std::size_t index = 0; index < count; ++index) { m_workers.emplace_back(make_executor(index), coordinator); }
    }
    template <thread_launcher_c<ThreadHandle> Launcher>
    std::error_code start(Coordinator & coordinator, Launcher & launcher) noexcept
    {
        for (Worker & worker : m_workers) {
            if (auto ec = worker.start(launcher)) {
                coordinator.requestStop();
                this->join();
                return ec;
            }
        }
        return {};
    }
    void join() noexcept { for (Worker & worker : m_workers) { worker.join(); } }
private:
    WorkerList m_workers;
};

} // namespace lcf::async::details
