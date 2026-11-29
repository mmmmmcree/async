#pragma once

#include <async/config/macros.h>
#include <async/core/driver/BasicDriver.h>

#include <atomic>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <retry_stream_c Stream, rejecting_sink_c Sink>
requires matched_c<Stream, Sink>
class BasicDispatcher
{
public:
    ~BasicDispatcher() noexcept = default;
    BasicDispatcher() = delete;
    BasicDispatcher(Stream & stream, Sink sink) : m_driver(stream, std::move(sink)) {}
    BasicDispatcher(const BasicDispatcher &) = delete;
    BasicDispatcher(BasicDispatcher &&) = delete;
    BasicDispatcher & operator=(const BasicDispatcher &) = delete;
    BasicDispatcher & operator=(BasicDispatcher &&) = delete;
public:
    StepReport dispatchOne() noexcept
    {
        if (m_driving.test_and_set(std::memory_order_acquire)) { return {}; }
        const auto report = m_driver.driveOne();
        m_driving.clear(std::memory_order_release);
        return report.getErrorCode() == std::errc::no_buffer_space ? StepReport {} : report;
    }
private:
    BasicDriver<Stream, Sink> m_driver;
    std::atomic_flag m_driving {};
};

} // namespace lcf::async
