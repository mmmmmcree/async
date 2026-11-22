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
using Clock = async::ServiceHandle::clock_t;

constexpr unsigned k_heartbeat_count = 10;
constexpr auto k_heartbeat_interval = 500ms;
constexpr std::array<std::string_view, 2> k_file_contents {"alpha beta gamma", "one two three four five"};
constexpr std::array<std::size_t, k_file_contents.size()> k_word_counts {3, 5};
using FilePaths = std::array<fs::path, k_file_contents.size()>;

class Heartbeat
{
public:
    std::error_code start(async::ServiceHandle handle) noexcept
    {
        m_handle = handle;
        m_started_at = Clock::now();
        m_next_beat = m_started_at + k_heartbeat_interval;
        m_handle->wakeAt(m_next_beat);
        return {};
    }
    std::error_code driveOne() noexcept
    {
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - m_started_at);
        ++m_beats;
        std::cout << std::format("Heartbeat {}/{} at {} ms\n", m_beats, k_heartbeat_count, elapsed.count());
        if (m_beats == k_heartbeat_count) {
            this->requestStop();
        } else {
            m_next_beat += k_heartbeat_interval;
            m_handle->wakeAt(m_next_beat);
        }
        return {};
    }
    void requestStop() noexcept { m_handle->notifyStopped(); }
    unsigned getBeatCount() const noexcept { return m_beats; }
private:
    std::optional<async::ServiceHandle> m_handle;
    Clock::time_point m_started_at;
    Clock::time_point m_next_beat;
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

struct FileWatchLoop
{
    std::error_code driveOne() noexcept
    {
        const auto report = m_watcher.poll();
        if (not report) { return report.error(); }
        if (not report->m_changed) { return async::errc::no_work; }
        m_change_pending = true;
        m_service_handle->notifyReady();
        return {};
    }
    std::error_code waitUntil(Clock::time_point deadline) noexcept
    {
        if constexpr (sandbox::FileWatcher::k_supported) { return m_watcher.waitUntil(deadline); }
        else { return m_wakeup.waitUntil(deadline); }
    }
    sandbox::FileWatcher & m_watcher;
    std::optional<async::ServiceHandle> m_service_handle {};
    async::notify::SemaphoreEvent m_wakeup {};
    bool m_change_pending = false;
};

template <typename Factory>
class FileChangeService
{
public:
    FileChangeService(FileWatchLoop & loop, Factory factory, const std::size_t & files_written) :
        m_loop(loop), m_factory(std::move(factory)), m_files_written(files_written) {}

    std::error_code start(async::ServiceHandle service_handle, async::SpawnHandle spawn_handle) noexcept
    {
        m_loop.m_service_handle = service_handle;
        m_spawn_handle = spawn_handle;
        return m_loop.m_watcher.startWatching();
    }
    std::error_code driveOne() noexcept
    {
        // This example opts into one-at-a-time pacing. Independent operations
        // can be spawned without the in-flight flag or the completion callback.
        if (m_in_flight.load(std::memory_order_acquire)) { return async::errc::no_work; }
        if (not std::exchange(m_loop.m_change_pending, false)) { return async::errc::no_work; }
        if (m_next_operation == m_files_written) {
            return async::errc::no_work;
        }
        try {
            auto [sender, receiver] = m_factory(m_next_operation);
            m_in_flight.store(true, std::memory_order_relaxed);
            const auto ec = m_spawn_handle.spawn(std::move(sender), std::move(receiver),
                [this, handle = *m_loop.m_service_handle]() noexcept {
                    m_in_flight.store(false, std::memory_order_release);
                    handle.notifyReady();
                });
            if (ec) {
                m_in_flight.store(false, std::memory_order_release);
                return ec;
            }
        } catch (const std::bad_alloc &) { return std::make_error_code(std::errc::not_enough_memory); }
        catch (const std::system_error & error) { return error.code(); }
        catch (...) { return async::errc::unexpected_exception; }
        ++m_next_operation;
        m_loop.m_change_pending = m_next_operation < m_files_written;
        return {};
    }
    void requestStop() noexcept
    {
        m_loop.m_watcher.stopWatching();
        m_loop.m_service_handle->notifyStopped();
        m_loop.m_service_handle.reset();
    }
    std::size_t getSubmittedCount() const noexcept { return m_next_operation; }
private:
    FileWatchLoop & m_loop;
    async::SpawnHandle m_spawn_handle {};
    Factory m_factory;
    const std::size_t & m_files_written;
    std::size_t m_next_operation = 0;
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

enum class CountResult { ePending, ePassed, eFailed };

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
        m_result.store(correct ? CountResult::ePassed : CountResult::eFailed);
    }
    template <typename Error> void set_error(Error &&) && noexcept { m_result.store(CountResult::eFailed); }
    void set_stopped() && noexcept { m_result.store(CountResult::eFailed); }

    std::atomic<CountResult> & m_result;
    std::size_t m_index;
    std::thread::id m_local_thread;
    bool m_count_on_owner;
};

bool run_services(std::uint32_t worker_count)
{
    SampleFiles files;
    sandbox::FileWatcher watcher {files.m_directory};
    FileWatchLoop loop {watcher};
    Heartbeat heartbeat;
    async::Context context;
    async::ContextInfo info;
    auto & memory = *std::pmr::new_delete_resource();
    info.setMemoryResources(memory, memory).setWorkerCount(worker_count).addService(heartbeat);
    const auto shared = info.addSharedScheduler();
    const auto local = info.addPort();

    const auto local_thread = std::this_thread::get_id();
    std::array<std::atomic<CountResult>, k_file_contents.size()> results {};
    const auto make_work = [&](std::size_t index) {
        const auto submit = context.getSubmissionPort();
        auto sender = ex::schedule(submit.getSchedulerHandle(shared))
            | ex::then([path = files.m_paths[index]] { return count_words(path); })
            | ex::continues_on(submit.getSchedulerHandle(local));
        return std::pair {std::move(sender), WordCountReceiver {results[index], index, local_thread, worker_count == 0}};
    };
    std::size_t files_written = 0;
    FileChangeService file_service {loop, make_work, files_written};
    if constexpr (sandbox::FileWatcher::k_supported) { info.addService(file_service); }
    if (const auto ec = context.create(std::move(info))) { throw std::system_error(ec); }

    struct Shutdown
    {
        decltype(context) & m_context;
        ~Shutdown() { (void)m_context.shutdown(); }
    } shutdown {context};

    if (const auto ec = context.start()) { throw std::system_error(ec); }

    auto local_port = context.getExecutionPort(local);
    const auto deadline = Clock::now() + 10s;
    bool closing = false;
    while (not context.isClosed() and Clock::now() < deadline) {
        const auto event_ec = loop.driveOne();
        if (event_ec and event_ec != async::errc::no_work) { throw std::system_error(event_ec); }
        const auto owner_step = context.driveOne();
        if (owner_step.isFailed()) { throw std::system_error(owner_step.getErrorCode()); }
        const auto local_step = local_port.executeOne();
        if (local_step.isFailed()) { throw std::system_error(local_step.getErrorCode()); }

        if constexpr (sandbox::FileWatcher::k_supported) {
            const auto file_due = files_written == 0 ? 2u : 6u;
            if (files_written < files.m_paths.size() and heartbeat.getBeatCount() >= file_due) {
                std::ofstream output {files.m_paths[files_written]};
                output << k_file_contents[files_written] << '\n';
                output.close();
                if (not output) { throw std::runtime_error("Cannot write sample file"); }
                ++files_written;
            }
        }

        const bool files_submitted = not sandbox::FileWatcher::k_supported or file_service.getSubmittedCount() == files.m_paths.size();
        if (not closing and files_submitted and heartbeat.getBeatCount() == k_heartbeat_count) {
            context.closeSubmissions();
            closing = true;
            continue;
        }
        if (context.isClosed() or owner_step.isSucceeded() or local_step.isSucceeded()) { continue; }
        // Bound the platform wait so the next iteration can also see Context work.
        const auto next_step = std::min({deadline, context.getServiceWakeTime(), Clock::now() + 20ms});
        if (const auto ec = loop.waitUntil(next_step)) { throw std::system_error(ec); }
    }
    const auto passed = [](const auto & result) { return result.load() == CountResult::ePassed; };
    const bool files_passed = not sandbox::FileWatcher::k_supported or std::ranges::all_of(results, passed);
    return context.isClosed() and closing and files_passed;
}

int main(int argc, char ** argv)
try {
    if (argc > 2) { std::cerr << "Ignoring extra arguments after the worker count.\n"; }
    std::uint32_t worker_count = 0;
    if (argc > 1) {
        const std::string_view argument {argv[1]};
        const auto * end = argument.data() + argument.size();
        const auto [parsed_end, error] = std::from_chars(argument.data(), end, worker_count);
        if (error == std::errc::result_out_of_range) {
            std::cerr << "Worker count exceeds the range of std::uint32_t.\n";
            return 1;
        }
        if (error != std::errc {} or parsed_end != end) {
            std::cerr << "Worker count must be a non-negative decimal integer.\n";
            return 1;
        }
    }
    if (run_services(worker_count)) { return 0; }
    std::cerr << "Service sandbox did not complete both services\n";
    return 1;
} catch (const std::exception & error) {
    std::cerr << "Service sandbox failed: " << error.what() << '\n';
    return 1;
}
