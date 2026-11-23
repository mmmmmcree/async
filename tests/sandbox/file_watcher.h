#pragma once

#include <chrono>
#include <expected>
#include <filesystem>
#include <system_error>

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <Windows.h>
#include <algorithm>
#include <utility>
#elif defined(__linux__)
#include <algorithm>
#include <array>
#include <cerrno>
#include <limits>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/inotify.h>
#include <unistd.h>
#include <utility>
#endif

namespace sandbox {

struct FileWatchReport
{
    bool m_changed = false;
};

#if defined(_WIN32)

class FileWatcher
{
    using Clock = std::chrono::steady_clock;

    static std::error_code windows_error() noexcept { return {static_cast<int>(GetLastError()), std::system_category()}; }
public:
    static constexpr bool k_supported = true;

    explicit FileWatcher(const std::filesystem::path & directory) :
        m_directory_p(&directory), m_wakeup(CreateEventW(nullptr, FALSE, FALSE, nullptr))
    {
        if (not m_wakeup) { throw std::system_error(windows_error()); }
    }
    ~FileWatcher()
    {
        this->stopWatching();
        (void)CloseHandle(m_wakeup);
    }
    FileWatcher(const FileWatcher &) = delete;
    FileWatcher & operator=(const FileWatcher &) = delete;

    std::error_code startWatching() noexcept
    {
        if (m_notification != INVALID_HANDLE_VALUE) { return std::make_error_code(std::errc::operation_in_progress); }
        m_notification = FindFirstChangeNotificationW(m_directory_p->c_str(), FALSE,
            FILE_NOTIFY_CHANGE_LAST_WRITE | FILE_NOTIFY_CHANGE_SIZE | FILE_NOTIFY_CHANGE_FILE_NAME);
        return m_notification == INVALID_HANDLE_VALUE ? windows_error() : std::error_code {};
    }
    void stopWatching() noexcept
    {
        if (m_notification != INVALID_HANDLE_VALUE) {
            (void)FindCloseChangeNotification(std::exchange(m_notification, INVALID_HANDLE_VALUE));
            m_native_ready = false;
        }
    }
    std::expected<FileWatchReport, std::error_code> poll() noexcept
    {
        if (m_notification == INVALID_HANDLE_VALUE) { return FileWatchReport {}; }
        const DWORD status = std::exchange(m_native_ready, false) ? WAIT_OBJECT_0 : WaitForSingleObject(m_notification, 0);
        if (status == WAIT_FAILED) { return std::unexpected(windows_error()); }
        if (status == WAIT_TIMEOUT) { return FileWatchReport {}; }
        if (not FindNextChangeNotification(m_notification)) { return std::unexpected(windows_error()); }
        return FileWatchReport {.m_changed = true};
    }
    std::error_code waitUntil(Clock::time_point deadline) noexcept
    {
        const HANDLE handles[] {m_wakeup, m_notification};
        const DWORD count = m_notification == INVALID_HANDLE_VALUE ? 1 : 2;
        const auto now = Clock::now();
        DWORD timeout = INFINITE;
        if (deadline <= now) { timeout = 0; }
        else if (deadline != Clock::time_point::max()) {
            const auto millis = std::chrono::ceil<std::chrono::milliseconds>(deadline - now).count();
            timeout = static_cast<DWORD>(std::min<std::chrono::milliseconds::rep>(millis, INFINITE - 1));
        }
        const auto status = WaitForMultipleObjects(count, handles, FALSE, timeout);
        if (status == WAIT_FAILED) { return windows_error(); }
        if (status == WAIT_OBJECT_0 + 1) { m_native_ready = true; }
        return {};
    }
    void wake() noexcept { (void)SetEvent(m_wakeup); }
private:
    const std::filesystem::path * m_directory_p;
    HANDLE m_wakeup;
    HANDLE m_notification = INVALID_HANDLE_VALUE;
    bool m_native_ready = false;
};

#elif defined(__linux__)

class FileWatcher
{
    using Clock = std::chrono::steady_clock;

    static std::error_code linux_error() noexcept { return {errno, std::generic_category()}; }
public:
    static constexpr bool k_supported = true;

    explicit FileWatcher(const std::filesystem::path & directory) :
        m_directory_p(&directory), m_wakeup(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK))
    {
        if (m_wakeup == -1) { throw std::system_error(linux_error()); }
    }
    ~FileWatcher()
    {
        this->stopWatching();
        (void)close(m_wakeup);
    }
    FileWatcher(const FileWatcher &) = delete;
    FileWatcher & operator=(const FileWatcher &) = delete;

    std::error_code startWatching() noexcept
    {
        if (m_notification != -1) { return std::make_error_code(std::errc::operation_in_progress); }
        const int notification = inotify_init1(IN_CLOEXEC | IN_NONBLOCK);
        if (notification == -1) { return linux_error(); }
        constexpr auto changes = IN_CLOSE_WRITE | IN_ATTRIB | IN_MOVED_FROM | IN_MOVED_TO | IN_DELETE | IN_ONLYDIR;
        if (inotify_add_watch(notification, m_directory_p->c_str(), changes) == -1) {
            const auto ec = linux_error();
            (void)close(notification);
            return ec;
        }
        m_notification = notification;
        return {};
    }
    void stopWatching() noexcept
    {
        if (m_notification != -1) { (void)close(std::exchange(m_notification, -1)); }
    }
    std::expected<FileWatchReport, std::error_code> poll() noexcept
    {
        if (m_notification == -1) { return FileWatchReport {}; }

        std::array<char, 4096> events;
        ssize_t size;
        do { size = read(m_notification, events.data(), events.size()); } while (size == -1 and errno == EINTR);
        if (size == -1 and errno != EAGAIN) { return std::unexpected(linux_error()); }
        return FileWatchReport {.m_changed = size > 0};
    }
    std::error_code waitUntil(Clock::time_point deadline) noexcept
    {
        pollfd sources[] {{m_wakeup, POLLIN, 0}, {m_notification, POLLIN, 0}};
        int status;
        do {
            const auto now = Clock::now();
            int timeout = -1;
            if (deadline <= now) { timeout = 0; }
            else if (deadline != Clock::time_point::max()) {
                const auto millis = std::chrono::ceil<std::chrono::milliseconds>(deadline - now).count();
                timeout = static_cast<int>(std::min<std::chrono::milliseconds::rep>(millis, std::numeric_limits<int>::max()));
            }
            status = ::poll(sources, 2, timeout);
        } while (status == -1 and errno == EINTR);
        if (status == -1) { return linux_error(); }
        if ((sources[0].revents | sources[1].revents) & (POLLERR | POLLHUP | POLLNVAL)) {
            return std::make_error_code(std::errc::io_error);
        }
        if (sources[0].revents & POLLIN) {
            eventfd_t wakes;
            int result;
            do { result = eventfd_read(m_wakeup, &wakes); } while (result == -1 and errno == EINTR);
            if (result == -1 and errno != EAGAIN) { return linux_error(); }
        }
        return {};
    }
    void wake() noexcept
    {
        while (eventfd_write(m_wakeup, 1) == -1 and errno == EINTR) {}
    }
private:
    const std::filesystem::path * m_directory_p;
    int m_wakeup;
    int m_notification = -1;
};

#else

class FileWatcher
{
public:
    static constexpr bool k_supported = false;

    explicit FileWatcher(const std::filesystem::path &) noexcept {}
    std::error_code startWatching() noexcept { return std::make_error_code(std::errc::operation_not_supported); }
    void stopWatching() noexcept {}
    std::expected<FileWatchReport, std::error_code> poll() noexcept { return FileWatchReport {}; }
    std::error_code waitUntil(std::chrono::steady_clock::time_point) noexcept
    { return std::make_error_code(std::errc::operation_not_supported); }
    void wake() noexcept {}
};

#endif

} // namespace sandbox
