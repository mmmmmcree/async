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
#include <utility>

namespace async = lcf::async;
namespace ex = async::exec;
using namespace std::chrono_literals;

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
    async::RuntimeContextInfo info;
    info.setMemoryResources(memory, memory).setWorkerCount(2).setDispatcherCount(2);
    const auto caller_port_token = info.addPort(async::Priority::eHigh);
    const auto shared_scheduler_token = info.addSharedScheduler();
    std::optional<async::RuntimeContext> runtime_context_slot;
    if (const auto ec = async::RuntimeContext::emplace(runtime_context_slot, std::move(info))) {
        std::cerr << ec.message() << '\n';
        return 1;
    }
    auto & runtime_context = *runtime_context_slot;
    const auto submission_port = runtime_context.getSubmissionPort(caller_port_token);
    auto shared_scheduler_handle = submission_port.getSchedulerHandle(shared_scheduler_token);
    shared_scheduler_handle.setPriority(async::Priority::eNormal);
    const auto caller_scheduler_handle = submission_port.getPortSchedulerHandle();

    struct BranchRun {
        std::binary_semaphore started {0};
        std::thread::id thread;
        bool overlapped = false;
    };
    BranchRun left, right;
    const auto branch = [&](int value, BranchRun & self, BranchRun & peer) {
        return ex::schedule(shared_scheduler_handle) | ex::then([value, &self, &peer]() noexcept {
            self.thread = std::this_thread::get_id();
            self.started.release();
            self.overlapped = peer.started.try_acquire_for(2s);
            return value;
        });
    };
    auto graph = ex::when_all(branch(20, left, right), branch(22, right, left))
        | ex::continues_on(caller_scheduler_handle);
    int sum = 0;
    std::thread::id merge_thread;
    std::stop_source done;
    auto operation = ex::connect(std::move(graph), MergeReceiver {sum, merge_thread, done});
    if (const auto ec = runtime_context.start()) { std::cerr << ec.message() << '\n'; return 1; }
    ex::start(operation);

    const auto caller_thread = std::this_thread::get_id();
    auto local_port = runtime_context.getExecutionPort(caller_port_token);
    while (not done.stop_requested()) {
        if (not local_port.waitAndExecuteOne(done.get_token()).isSucceeded()) { break; }
    }

    if (not done.stop_requested()) { runtime_context.requestStop(); }
    if (const auto ec = runtime_context.drain()) { std::cerr << ec.message() << '\n'; return 1; }
    const auto role = [&](std::thread::id id) {
        if (id == std::thread::id {}) { return "did not run"; }
        return id == caller_thread ? "caller" : "worker";
    };
    const bool parallel = left.overlapped and right.overlapped and left.thread != right.thread;
    const bool on_caller = merge_thread == caller_thread;
    std::cout << std::format(
        "left  [shared scheduler]  thread {} ({})\n"
        "right [shared scheduler]  thread {} ({})\n"
        "caller driving local port thread {}\n"
        "merge [local scheduler]   thread {} ({})\n"
        "parallel: {}, merge on caller: {}, sum: {}\n",
        left.thread, role(left.thread), right.thread, role(right.thread),
        caller_thread, merge_thread, role(merge_thread), parallel, on_caller, sum);
    return parallel and left.thread != caller_thread and right.thread != caller_thread and on_caller and sum == 42 ? 0 : 1;
}
