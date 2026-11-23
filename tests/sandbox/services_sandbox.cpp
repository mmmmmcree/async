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
#include <new>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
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
        m_behavior_handle = behavior_handle;
        m_started_at = Clock::now();
        m_behavior_handle->wakeAt(m_started_at + k_heartbeat_interval);
        return {};
    }
    std::error_code driveOne() noexcept
    {
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - m_started_at);
        ++m_beats;
        std::cout << std::format("Heartbeat {}/{} at {} ms\n", m_beats, k_heartbeat_count, elapsed.count());
        if (m_beats == k_heartbeat_count) { this->requestStop(); }
        else { m_behavior_handle->wakeAt(m_started_at + k_heartbeat_interval * (m_beats + 1)); }
        return {};
    }
    void requestStop() noexcept { m_behavior_handle->notifyStopped(); }
    unsigned getBeatCount() const noexcept { return m_beats; }
private:
    std::optional<async::EventBehaviorHandle> m_behavior_handle;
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

struct FileChangeSource
{
    std::error_code driveOne() noexcept
    {
        const auto report = m_watcher.poll();
        if (not report) { return report.error(); }
        if (not report->m_changed or m_observed_count == m_written_count) { return async::errc::no_work; }
        m_observed_count = m_written_count;
        m_behavior_handle->notifyReady();
        return {};
    }

    sandbox::FileWatcher & m_watcher;
    const std::size_t & m_written_count;
    std::optional<async::EventBehaviorHandle> m_behavior_handle;
    std::size_t m_observed_count = 0;
};

template <typename Factory>
class FileChangeBehavior
{
public:
    FileChangeBehavior(FileChangeSource & source, Factory factory, bool paced) :
        m_source(source), m_factory(std::move(factory)), m_paced(paced) {}
public:
    std::error_code start(async::EventBehaviorHandle behavior_handle, async::SpawnHandle spawn_handle) noexcept
    {
        m_source.m_behavior_handle = behavior_handle;
        m_spawn_handle = spawn_handle;
        return {};
    }
    std::error_code driveOne() noexcept
    {
        if (m_submitted_count == m_source.m_observed_count) { return async::errc::no_work; }
        if (m_paced and m_in_flight.load(std::memory_order_acquire)) { return async::errc::no_work; }
        auto operation = m_spawn_handle.spawn([&] { return m_factory(m_submitted_count); },
            [this, behavior_handle = *m_source.m_behavior_handle]() noexcept {
                if (not m_paced) { return; }
                m_in_flight.store(false, std::memory_order_release);
                behavior_handle.notifyReady();
            });
        if (not operation) { return operation.error(); }
        if (m_paced) { m_in_flight.store(true, std::memory_order_relaxed); }
        ex::start(std::move(*operation));
        if (++m_submitted_count == k_file_contents.size()) { this->requestStop(); }
        else if (not m_paced and m_submitted_count < m_source.m_observed_count) { m_source.m_behavior_handle->notifyReady(); }
        return {};
    }
    void requestStop() noexcept { m_source.m_behavior_handle->notifyStopped(); }
private:
    FileChangeSource & m_source;
    async::SpawnHandle m_spawn_handle {};
    Factory m_factory;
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
    sandbox::FileWatcher watcher {files.m_directory};
    async::notify::SemaphoreEvent software_event;
    auto & wait_source = [&]() -> auto & {
        if constexpr (sandbox::FileWatcher::k_supported) { return watcher; }
        else { return software_event; }
    }();
    Heartbeat heartbeat;
    const async::WakeHandle wake_handle {wait_source};
    async::EventContext event_context {wake_handle};
    async::OperationContext operation_context {wake_handle};
    async::OperationContextInfo info;
    auto & memory = *std::pmr::new_delete_resource();
    info.setMemoryResources(memory, memory).setWorkerCount(worker_count);
    const auto shared_scheduler_token = info.addSharedScheduler();
    const auto local_port_token = info.addPort();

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
    FileChangeSource file_source {watcher, files_written};
    FileChangeBehavior file_behavior {file_source, make_work, paced};
    const auto check = [](std::error_code ec) {
        if (ec and ec != async::errc::no_work) { throw std::system_error(ec); }
        return not ec;
    };
    async::EventContextInfo event_info;
    event_info.setMemoryResource(memory).addBehavior(heartbeat);
    if constexpr (sandbox::FileWatcher::k_supported) {
        event_info.addBehavior(file_behavior).addSource(file_source);
        check(watcher.startWatching());
    }
    check(event_context.create(event_info));
    check(operation_context.create(std::move(info)));

    struct Shutdown
    {
        async::EventContext & m_event_context;
        async::OperationContext & m_operation_context;
        ~Shutdown()
        {
            m_operation_context.requestStop();
            (void)m_operation_context.drain();
            (void)m_event_context.drain();
        }
    } shutdown {event_context, operation_context};

    check(operation_context.start());
    check(event_context.start(operation_context.getSpawnHandle()));

    auto local_port = operation_context.getExecutionPort(local_port_token);
    const auto deadline = Clock::now() + 10s;
    while (not operation_context.isClosed() and Clock::now() < deadline) {
        const bool source_progress = check(event_context.pollOneSource());
        auto * ready_event_p = event_context.getReadyEventStream().pullOne();
        if (ready_event_p) { check(ready_event_p->driveOne()); }
        if (event_context.isStopped()) { operation_context.closeManagedStarts(); }
        const auto shared_step = operation_context.driveOne();
        check(shared_step.getErrorCode());
        const auto local_step = local_port.executeOne();
        check(local_step.getErrorCode());
        if constexpr (sandbox::FileWatcher::k_supported) {
            if (files_written < k_file_write_beats.size() and heartbeat.getBeatCount() >= k_file_write_beats[files_written]) {
                std::ofstream output {files.m_paths[files_written]};
                output << k_file_contents[files_written] << '\n';
                output.close();
                if (not output) { throw std::runtime_error("Cannot write sample file"); }
                ++files_written;
            }
        }
        if (operation_context.isClosed() or source_progress or ready_event_p or shared_step.isSucceeded() or local_step.isSucceeded()) { continue; }
        check(wait_source.waitUntil(std::min(deadline, event_context.getWakeTime())));
    }
    return operation_context.isClosed() and event_context.isStopped() and (not sandbox::FileWatcher::k_supported
        or std::ranges::all_of(results, [](const auto & result) { return result.load(); }));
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
