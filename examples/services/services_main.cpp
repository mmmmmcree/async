#include <async/async.h>
#include "platform/file_watcher.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <filesystem>
#include <format>
#include <fstream>
#include <iostream>
#include <memory_resource>
#include <random>
#include <semaphore>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>

namespace async = lcf::async;
namespace ex = async::exec;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
using Clock = async::RuntimeContext::clock_t;

constexpr unsigned k_heartbeat_count = 10;
constexpr auto k_heartbeat_interval = 500ms;
constexpr std::array k_file_write_beats {2u, k_heartbeat_count};
constexpr std::array<std::string_view, 2> k_file_contents {"alpha beta gamma", "one two three four five"};
constexpr std::array<std::size_t, k_file_contents.size()> k_word_counts {3, 5};
using FilePaths = std::array<fs::path, k_file_contents.size()>;

class SampleFiles
{
public:
    SampleFiles() :
        m_directory(fs::temp_directory_path() / std::format("lcf-async-tasks-{}-{}", Clock::now().time_since_epoch().count(), std::random_device {}())),
        m_paths {m_directory / "first.txt", m_directory / "second.txt"}
    {
        if (not fs::create_directory(m_directory)) { throw std::runtime_error("Cannot create sample directory"); }
    }
    ~SampleFiles()
    {
        std::error_code ec;
        for (const auto & path : m_paths) { fs::remove(path, ec); }
        fs::remove(m_directory, ec);
    }
    SampleFiles(const SampleFiles &) = delete;
    SampleFiles & operator=(const SampleFiles &) = delete;

    const fs::path m_directory;
    const FilePaths m_paths;
};

class FileChangeSource
{
    class SoftwareWaitBackend
    {
    public:
        explicit SoftwareWaitBackend(const fs::path &) noexcept {}
        std::error_code waitUntil(Clock::time_point deadline) noexcept
        {
            const bool acquired = deadline == Clock::time_point::max() ? (m_semaphore.acquire(), true) : m_semaphore.try_acquire_until(deadline);
            if (acquired) { m_pending.store(false, std::memory_order_release); }
            return {};
        }
        void wake() noexcept
        {
            if (not m_pending.exchange(true, std::memory_order_acq_rel)) { m_semaphore.release(); }
        }
    private:
        std::atomic<bool> m_pending {false};
        std::binary_semaphore m_semaphore {0};
    };
    using Backend = std::conditional_t<sandbox::FileWatcher::k_supported, sandbox::FileWatcher, SoftwareWaitBackend>;
public:
    FileChangeSource(const fs::path & directory, const std::size_t & written_count) :
        m_backend(directory), m_written_count(written_count)
    {
        if constexpr (sandbox::FileWatcher::k_supported) {
            if (const auto ec = m_backend.startWatching()) { throw std::system_error(ec); }
        }
    }
public:
    async::StepReport poll() noexcept
    {
        if constexpr (sandbox::FileWatcher::k_supported) {
            const auto report = m_backend.poll();
            if (not report) { return async::StepReport::make_from_error_code(report.error()); }
            if (not report->m_changed or m_observed_count == m_written_count) { return {}; }
        } else if (m_observed_count == m_written_count) {
            return {};
        }
        const std::size_t newly_observed = m_written_count - m_observed_count;
        m_observed_count = m_written_count;
        for (std::size_t i = 0; i < newly_observed; ++i) { m_signal.notify(); }
        return async::StepReport::make_from_succeeded();
    }
    async::EventWaitSender waitChange() noexcept { return m_signal.wait(); }
    std::error_code waitUntil(Clock::time_point deadline) noexcept
    {
        if (deadline == Clock::time_point::min()) { return {}; }
        return m_backend.waitUntil(deadline);
    }
    bool canWait() const noexcept
    {
        if constexpr (sandbox::FileWatcher::k_supported) { return true; }
        return m_observed_count == m_written_count;
    }
    void wake() noexcept { m_backend.wake(); }
private:
    Backend m_backend;
    const std::size_t & m_written_count;
    std::size_t m_observed_count = 0;
    async::EventSignal m_signal;
};

struct WordCount
{
    std::size_t m_words;
    std::thread::id m_thread;
};

WordCount count_words(const fs::path & path)
{
    std::ifstream input {path};
    if (not input) { throw std::runtime_error("Cannot read the changed file"); }
    std::size_t words = 0;
    for (std::string word; input >> word;) { ++words; }
    if (input.bad()) { throw std::runtime_error("Cannot finish reading the changed file"); }
    return {words, std::this_thread::get_id()};
}

ex::task<void> heartbeat_task(std::allocator_arg_t, std::pmr::polymorphic_allocator<std::byte>,
    auto timed_sched, async::RuntimeContext & runtime_context, std::atomic<unsigned> & beats,
    std::thread::id local_thread, bool expect_on_owner, std::atomic<bool> & thread_ok)
{
    const auto started_at = Clock::now();
    bool all_threads_ok = true;
    for (unsigned beat = 1; beat <= k_heartbeat_count; ++beat) {
        co_await ex::ext::schedule_at(timed_sched, started_at + beat * k_heartbeat_interval);
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - started_at);
        if ((std::this_thread::get_id() == local_thread) != expect_on_owner) { all_threads_ok = false; }
        beats.store(beat, std::memory_order_release);
        std::cout << std::format("Heartbeat {}/{} at {} ms\n", beat, k_heartbeat_count, elapsed.count());
        runtime_context.wake();
    }
    thread_ok.store(all_threads_ok, std::memory_order_release);
}

ex::task<void> file_watcher_task(std::allocator_arg_t, std::pmr::polymorphic_allocator<std::byte>,
    FileChangeSource & source, auto worker_sched, auto local_sched, const FilePaths & paths,
    std::array<std::atomic<bool>, k_file_contents.size()> & results,
    std::thread::id local_thread, bool count_on_owner, bool paced)
{
    ex::counting_scope in_flight;
    const auto alloc_env = ex::prop {ex::get_allocator, co_await ex::read_env(ex::get_allocator)};

    for (std::size_t i = 0; i < k_file_contents.size(); ++i) {
        co_await source.waitChange();
        auto work = ex::schedule(worker_sched) |
        ex::then([path = paths[i]] { return count_words(path); }) |
        ex::continues_on(local_sched) |
        ex::then([&, i](WordCount count) noexcept {
            const bool ok = count.m_words == k_word_counts[i] and
                std::this_thread::get_id() == local_thread and
                (count.m_thread == local_thread) == count_on_owner;
            std::cout << "File change " << i + 1 << ", total words: " << count.m_words << '\n';
            if (not ok) { std::cerr << "Unexpected word count or execution thread for file change " << i + 1 << '\n'; }
            results[i].store(ok, std::memory_order_release);
        }) | ex::upon_error([](auto &&) noexcept {});
        if (paced) { co_await std::move(work); }
        else { ex::spawn(std::move(work), in_flight.get_token(), alloc_env); }
    }
    co_await in_flight.join();
}

bool run_tasks(std::uint32_t worker_count, bool paced)
{
    SampleFiles files;
    auto & memory = *std::pmr::new_delete_resource();
    std::size_t files_written = 0;
    FileChangeSource file_source {files.m_directory, files_written};

    async::RuntimeContextInfo info;
    info.setMemoryResources(memory, memory)
        .setWorkerCount(worker_count)
        .setWakeTarget(file_source);
    const auto shared_scheduler_token = info.addSharedScheduler();
    const auto local_port_token = info.addPort();
    async::RuntimeContext runtime_context {std::move(info)};

    const auto submission_port = runtime_context.getSubmissionPort();
    const auto worker_sched = submission_port.getSchedulerHandle(shared_scheduler_token);
    const auto local_sched = submission_port.getSchedulerHandle(local_port_token);
    const auto timed_sched = runtime_context.getTimedScheduler(worker_sched);

    const auto local_thread = std::this_thread::get_id();
    std::atomic<unsigned> beats {0};
    std::atomic<bool> heartbeat_thread_ok {false};
    std::array<std::atomic<bool>, k_file_contents.size()> results {};
    const std::pmr::polymorphic_allocator<std::byte> frame_alloc {&memory};
    const auto alloc_env = ex::prop {ex::get_allocator, frame_alloc};
    const auto scope_token = runtime_context.getScopeToken();
    async::ContextGuard guard {runtime_context};

    if (const auto ec = runtime_context.start()) { throw std::system_error(ec); }
    ex::spawn(
        ex::starts_on(worker_sched, heartbeat_task(std::allocator_arg, frame_alloc,
            timed_sched, runtime_context, beats, local_thread, worker_count == 0, heartbeat_thread_ok))
            | ex::upon_error([](auto &&) noexcept {}),
        scope_token, alloc_env);
    ex::spawn(
        ex::starts_on(worker_sched, file_watcher_task(std::allocator_arg, frame_alloc,
            file_source, worker_sched, local_sched, files.m_paths, results,
            local_thread, worker_count == 0, paced))
            | ex::upon_error([](auto &&) noexcept {}),
        scope_token, alloc_env);

    auto local_port = runtime_context.getExecutionPort(local_port_token);
    while (guard.isRunning()) {
        if (const auto ec = file_source.poll().getErrorCode()) { throw std::system_error(ec); }
        if (const auto ec = runtime_context.driveOne().getErrorCode()) { throw std::system_error(ec); }
        if (const auto ec = local_port.executeOne().getErrorCode()) { throw std::system_error(ec); }
        if (files_written < k_file_write_beats.size() and beats.load(std::memory_order_acquire) >= k_file_write_beats[files_written]) {
            std::ofstream output {files.m_paths[files_written]};
            output << k_file_contents[files_written] << '\n';
            output.close();
            if (not output) { throw std::runtime_error("Cannot write sample file"); }
            ++files_written;
        }
        if (async::can_wait(file_source, runtime_context, local_port)) {
            if (const auto ec = file_source.waitUntil(runtime_context.getWakeTime())) { throw std::system_error(ec); }
        }
    }
    return beats.load(std::memory_order_acquire) == k_heartbeat_count
        and heartbeat_thread_ok.load(std::memory_order_acquire)
        and std::ranges::all_of(results, [](const auto & result) { return result.load(std::memory_order_acquire); });
}

int main(int argc, char ** argv)
try {
    if (argc > 3 or (argc == 3 and std::string_view {argv[2]} != "--unpaced")) {
        std::cerr << "Usage: async_example_services [worker-count] [--unpaced]\n";
        return 1;
    }
    std::uint32_t worker_count = 0;
    if (argc > 1) {
        const std::string_view argument {argv[1]};
        const auto * end = argument.data() + argument.size();
        const auto [parsed_end, error] = std::from_chars(argument.data(), end, worker_count);
        if (error != std::errc {} or parsed_end != end) {
            throw std::invalid_argument("Worker count must be a non-negative decimal integer in the uint32_t range");
        }
    }
    if (run_tasks(worker_count, argc < 3)) { return 0; }
    std::cerr << "Task sandbox did not complete both tasks\n";
    return 1;
} catch (const std::exception & error) {
    std::cerr << "Task sandbox failed: " << error.what() << '\n';
    return 1;
}
