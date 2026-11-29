#include "library_under_test.h"
#include "file_watcher.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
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
using Clock = async::EventBehaviorHandle::clock_t;

constexpr unsigned k_heartbeat_count = 10;
constexpr auto k_heartbeat_interval = 500ms;
constexpr std::array k_file_write_beats {2u, k_heartbeat_count};
constexpr std::array<std::string_view, 2> k_file_contents {"alpha beta gamma", "one two three four five"};
constexpr std::array<std::size_t, k_file_contents.size()> k_word_counts {3, 5};
using FilePaths = std::array<fs::path, k_file_contents.size()>;

class Heartbeat
{
public:
    std::error_code start(async::EventBehaviorHandle behavior_handle) noexcept
    {
        m_started_at = Clock::now();
        behavior_handle.wakeAt(m_started_at + k_heartbeat_interval);
        return {};
    }
    async::StepReport driveOne(async::EventBehaviorHandle behavior_handle) noexcept
    {
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - m_started_at);
        ++m_beats;
        std::cout << std::format("Heartbeat {}/{} at {} ms\n", m_beats, k_heartbeat_count, elapsed.count());
        if (m_beats == k_heartbeat_count) { this->requestStop(behavior_handle); }
        else { behavior_handle.wakeAt(m_started_at + (m_beats + 1) * k_heartbeat_interval); }
        return async::StepReport::make_from_succeeded();
    }
    void requestStop(async::EventBehaviorHandle behavior_handle) noexcept { behavior_handle.notifyStopped(); }
    unsigned getBeatCount() const noexcept { return m_beats; }
private:
    Clock::time_point m_started_at;
    unsigned m_beats = 0;
};

class SampleFiles
{
public:
    SampleFiles() :
        m_directory(fs::temp_directory_path() /
            std::format("lcf-async-services-{}-{}", Clock::now().time_since_epoch().count(), std::random_device {}())),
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
            const bool acquired = deadline == Clock::time_point::max()
                ? (m_semaphore.acquire(), true)
                : m_semaphore.try_acquire_until(deadline);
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
    async::StepReport driveOne(async::EventBehaviorHandle behavior_handle) noexcept
    {
        if constexpr (sandbox::FileWatcher::k_supported) {
            const auto report = m_backend.poll();
            if (not report) { return async::StepReport::make_from_error_code(report.error()); }
            if (not report->m_changed or m_observed_count == m_written_count) { return {}; }
        } else if (m_observed_count == m_written_count) {
            return {};
        }
        m_observed_count = m_written_count;
        behavior_handle.notifyReady();
        return async::StepReport::make_from_succeeded();
    }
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
    std::size_t getObservedCount() const noexcept { return m_observed_count; }
private:
    Backend m_backend;
    const std::size_t & m_written_count;
    std::size_t m_observed_count = 0;
};

class FileChangeBehavior
{
public:
    FileChangeBehavior(const FileChangeSource & source, async::AnyOperationFactoryRef<std::size_t> factory, bool paced) :
        m_source(source), m_factory(factory), m_paced(paced) {}
public:
    std::error_code start() noexcept { return {}; }
    async::StepReport driveOne(async::EventBehaviorHandle behavior_handle, async::OperationSpawnHandle spawn_handle) noexcept
    {
        if (m_submitted_count == m_source.getObservedCount()) { return {}; }
        if (m_paced and m_in_flight.load(std::memory_order_acquire)) { return {}; }
        auto operation = spawn_handle.spawn(m_factory, m_submitted_count,
            [this, behavior_handle]() noexcept {
                if (not m_paced) { return; }
                m_in_flight.store(false, std::memory_order_release);
                behavior_handle.notifyReady();
            });
        if (not operation) { return async::StepReport::make_from_error_code(operation.error()); }
        if (m_paced) { m_in_flight.store(true, std::memory_order_relaxed); }
        ex::start(std::move(*operation));
        if (++m_submitted_count == k_file_contents.size()) { behavior_handle.notifyStopped(); }
        else if (not m_paced and m_submitted_count < m_source.getObservedCount()) { behavior_handle.notifyReady(); }
        return async::StepReport::make_from_succeeded();
    }
private:
    const FileChangeSource & m_source;
    async::AnyOperationFactoryRef<std::size_t> m_factory;
    bool m_paced;
    std::size_t m_submitted_count = 0;
    std::atomic<bool> m_in_flight {false};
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

struct WordCountReceiver
{
    using receiver_concept = async::protocols::receiver_t;

    void set_value(WordCount count) && noexcept
    {
        const bool counted_on_owner = count.m_thread == m_local_thread;
        const bool correct = count.m_words == k_word_counts[m_index]
            and std::this_thread::get_id() == m_local_thread and counted_on_owner == m_count_on_owner;
        std::cout << "File change " << m_index + 1 << ", total words: " << count.m_words << '\n';
        if (not correct) { std::cerr << "Unexpected word count or execution thread for file change " << m_index + 1 << '\n'; }
        m_passed.store(correct);
    }
    template <typename Error> void set_error(Error &&) && noexcept {}
    void set_stopped() && noexcept {}

    std::atomic<bool> & m_passed;
    std::size_t m_index;
    std::thread::id m_local_thread;
    bool m_count_on_owner;
};

bool run_services(std::uint32_t worker_count, bool paced)
{
    SampleFiles files;
    Heartbeat heartbeat;
    async::EventContextInfo event_ctx_info;
    async::OperationContextInfo operation_ctx_info;
    async::EventContext event_context;
    async::OperationContext operation_context;
    auto & memory = *std::pmr::new_delete_resource();
    operation_ctx_info
        .setMemoryResources(memory, memory)
        .setWorkerCount(worker_count)
        .setWakeTarget(event_context);
    const auto shared_scheduler_token = operation_ctx_info.addSharedScheduler();
    const auto local_port_token = operation_ctx_info.addPort();

    const auto local_thread = std::this_thread::get_id();
    std::array<std::atomic<bool>, k_file_contents.size()> results {};
    const auto make_work = [&](std::size_t index) {
        const auto submission_port = operation_context.getSubmissionPort();
        auto sender = ex::schedule(submission_port.getSchedulerHandle(shared_scheduler_token))
            | ex::then([path = files.m_paths[index]] { return count_words(path); })
            | ex::continues_on(submission_port.getSchedulerHandle(local_port_token));
        return std::pair {std::move(sender), WordCountReceiver {results[index], index, local_thread, worker_count == 0}};
    };
    std::size_t files_written = 0;
    FileChangeSource file_source {files.m_directory, files_written};
    FileChangeBehavior file_behavior {file_source, async::AnyOperationFactoryRef<std::size_t> {make_work}, paced};
    event_ctx_info
        .setMemoryResource(memory)
        .setSpawnTarget(operation_context)
        .addBehavior(heartbeat)
        .addBehavior(file_behavior)
        .addSource(file_source, file_behavior)
        .setWakeTarget(file_source);
    if (const auto ec = event_context.create(std::move(event_ctx_info))) { throw std::system_error(ec); }
    if (const auto ec = operation_context.create(std::move(operation_ctx_info))) { throw std::system_error(ec); }

    async::ContextGuard guard {event_context, operation_context};
    if (const auto ec = operation_context.start()) { throw std::system_error(ec); }
    if (const auto ec = event_context.start()) { throw std::system_error(ec); }

    auto local_port = operation_context.getExecutionPort(local_port_token);
    while (guard.isRunning()) {
        const async::StepReport source_step_report = event_context.pollOneSource();
        if (const auto ec = source_step_report.getErrorCode()) { throw std::system_error(ec); }
        const async::StepReport event_step_report = event_context.driveOne();
        if (const auto ec = event_step_report.getErrorCode()) { throw std::system_error(ec); }
        const async::StepReport shared_step_report = operation_context.driveOne();
        if (const auto ec = shared_step_report.getErrorCode()) { throw std::system_error(ec); }
        const async::StepReport local_step_report = local_port.executeOne();
        if (const auto ec = local_step_report.getErrorCode()) { throw std::system_error(ec); }
        if (files_written < k_file_write_beats.size() and heartbeat.getBeatCount() >= k_file_write_beats[files_written]) {
            std::ofstream output {files.m_paths[files_written]};
            output << k_file_contents[files_written] << '\n';
            output.close();
            if (not output) { throw std::runtime_error("Cannot write sample file"); }
            ++files_written;
        }
        if (async::can_wait(file_source, event_context, operation_context, local_port)) {
            if (const auto ec = file_source.waitUntil(event_context.getWakeTime())) { throw std::system_error(ec); }
        }
    }
    return heartbeat.getBeatCount() == k_heartbeat_count and std::ranges::all_of(results, [](const auto & result) { return result.load(); });
}

int main(int argc, char ** argv)
try {
    if (argc > 3 or (argc == 3 and std::string_view {argv[2]} != "--unpaced")) {
        std::cerr << "Usage: async_sandbox_services [worker-count] [--unpaced]\n";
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
    if (run_services(worker_count, argc < 3)) { return 0; }
    std::cerr << "Service sandbox did not complete both services\n";
    return 1;
} catch (const std::exception & error) {
    std::cerr << "Service sandbox failed: " << error.what() << '\n';
    return 1;
}
