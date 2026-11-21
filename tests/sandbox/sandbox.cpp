#include "library_under_test.h"
#include <array>
#include <chrono>
#include <format>
#include <iostream>
#include <memory_resource>
#include <optional>
#include <semaphore>
#include <stop_token>
#include <thread>

namespace async = lcf::async;
namespace ex = async::exec;
using namespace std::chrono_literals;

template <async::operation_state_c Operation>
class OneShotTimer
{
public:
    ~OneShotTimer() noexcept = default;
    OneShotTimer() = delete;
    explicit OneShotTimer(Operation & operation) noexcept : m_operation_p(&operation) {}
    OneShotTimer(const OneShotTimer &) = delete;
    OneShotTimer(OneShotTimer &&) = delete;
    OneShotTimer & operator=(const OneShotTimer &) = delete;
    OneShotTimer & operator=(OneShotTimer &&) = delete;
    std::error_code start(async::ServiceHandle handle) noexcept
    {
        m_handle = handle;
        handle.wakeAfter(20ms);
        return {};
    }
    std::error_code driveOne() noexcept
    {
        ex::start(*m_operation_p);
        m_handle->notifyStopped();
        return {};
    }
    void requestStop() noexcept { m_handle->notifyStopped(); }
private:
    Operation * m_operation_p;
    std::optional<async::ServiceHandle> m_handle;
};

class MergeReceiver
{
public:
    using receiver_concept = async::protocols::receiver_t;
    ~MergeReceiver() noexcept = default;
    MergeReceiver() = delete;
    MergeReceiver(int & sum, std::thread::id & thread, std::stop_source & done) noexcept :
        m_sum_p(&sum), m_thread_p(&thread), m_done_p(&done) {}
    MergeReceiver(const MergeReceiver &) noexcept = default;
    MergeReceiver(MergeReceiver &&) noexcept = default;
    MergeReceiver & operator=(const MergeReceiver &) noexcept = default;
    MergeReceiver & operator=(MergeReceiver &&) noexcept = default;
    void set_value(int left, int right) && noexcept
    {
        *m_thread_p = std::this_thread::get_id();
        *m_sum_p = left + right;
        m_done_p->request_stop();
    }
    template <typename Error> void set_error(Error &&) && noexcept { m_done_p->request_stop(); }
    void set_stopped() && noexcept { m_done_p->request_stop(); }
private:
    int * m_sum_p;
    std::thread::id * m_thread_p;
    std::stop_source * m_done_p;
};

int main()
{
    std::array<std::byte, 16 * 1024> storage;
    std::pmr::monotonic_buffer_resource memory {storage.data(), storage.size(), std::pmr::null_memory_resource()};
    async::Context context;
    std::optional<async::PortToken> caller;
    std::optional<async::SchedulerToken> shared;
    {
        async::ContextInfo info;
        info.setMemoryResources(memory, memory).setWorkerCount(2).setDispatcherCount(2).setServiceCapacity(1);
        caller = info.addPort(async::Priority::eHigh);
        shared = info.addSharedScheduler();
        if (const auto ec = context.create(info)) { std::cerr << ec.message() << '\n'; return 1; }
    }
    const auto submission_port = context.getSubmissionPort(*caller);
    auto shared_scheduler = submission_port.getSchedulerHandle(*shared);
    shared_scheduler.setPriority(async::Priority::eNormal);
    const auto caller_scheduler = submission_port.getPortSchedulerHandle();

    struct BranchRun {
        std::binary_semaphore started {0};
        std::thread::id thread;
        bool overlapped = false;
    };
    BranchRun left, right;
    const auto branch = [&](int value, BranchRun & self, BranchRun & peer) {
        return ex::schedule(shared_scheduler) | ex::then([value, &self, &peer]() noexcept {
            self.thread = std::this_thread::get_id();
            self.started.release();
            self.overlapped = peer.started.try_acquire_for(2s);
            return value;
        });
    };
    auto graph = ex::when_all(branch(20, left, right), branch(22, right, left))
        | ex::continues_on(caller_scheduler);
    int sum = 0;
    std::thread::id merge_thread;
    std::stop_source done;
    auto operation = ex::connect(std::move(graph), MergeReceiver {sum, merge_thread, done});
    OneShotTimer timer {operation};
    if (const auto ec = context.registerService(timer)) { std::cerr << ec.message() << '\n'; return 1; }

    std::error_code run_ec;
    std::thread driver {[&] { run_ec = context.run(); }};
    const auto driver_thread = driver.get_id();
    const auto caller_thread = std::this_thread::get_id();
    auto execution_port = context.getExecutionPort(*caller);
    while (not done.stop_requested()) {
        if (not execution_port.waitAndExecuteOne(done.get_token())) { break; }
    }
    if (done.stop_requested()) { context.closeSubmissions(); }
    else { context.requestStopProcessing(); }
    driver.join();
    if (run_ec) { std::cerr << run_ec.message() << '\n'; return 1; }
    const auto role = [&](std::thread::id id) {
        if (id == std::thread::id {}) { return "did not run"; }
        if (id == driver_thread) { return "driver"; }
        return id == caller_thread ? "caller" : "worker";
    };
    const bool parallel = left.overlapped and right.overlapped and left.thread != right.thread;
    const bool on_caller = merge_thread == caller_thread;
    std::cout << std::format(
        "context.run()             thread {}\n"
        "left  [shared scheduler]  thread {} ({})\n"
        "right [shared scheduler]  thread {} ({})\n"
        "caller driving local port thread {}\n"
        "merge [local scheduler]   thread {} ({})\n"
        "parallel: {}, merge on caller: {}, sum: {}\n",
        driver_thread, left.thread, role(left.thread), right.thread, role(right.thread),
        caller_thread, merge_thread, role(merge_thread), parallel, on_caller, sum);
    return parallel and left.thread != caller_thread and right.thread != caller_thread and on_caller and sum == 42 ? 0 : 1;
}
