#pragma once

#include <async/config/macros.h>
#include <async/core/driver/declarations/enums.h>

#include <cstdint>
#include <system_error>

LCF_ASYNC_EXPORT
namespace lcf::async {

class StepReport
{
public:
    ~StepReport() noexcept = default;
    StepReport() noexcept = default;
    StepReport(const StepReport &) noexcept = default;
    StepReport(StepReport &&) noexcept = default;
    StepReport & operator=(const StepReport &) noexcept = default;
    StepReport & operator=(StepReport &&) noexcept = default;
public:
    static StepReport make_from_succeeded(std::uint64_t count = 1) noexcept { return {StepResult::eSucceeded, count, {}}; }
    static StepReport make_from_stopped(std::uint64_t count = 0) noexcept { return {StepResult::eStopped, count, {}}; }
    static StepReport make_from_error_code(std::error_code ec, std::uint64_t count = 0) noexcept
    { return {ec ? StepResult::eFailed : (count ? StepResult::eSucceeded : StepResult::eIdle), count, ec}; }
public:
    constexpr StepResult getResult() const noexcept { return m_result; }
    constexpr bool isIdle() const noexcept { return m_result == StepResult::eIdle; }
    constexpr bool isSucceeded() const noexcept { return m_result == StepResult::eSucceeded; }
    constexpr bool isStopped() const noexcept { return m_result == StepResult::eStopped; }
    constexpr bool isFailed() const noexcept { return m_result == StepResult::eFailed; }
    constexpr std::uint64_t getCount() const noexcept { return m_count; }
    std::error_code getErrorCode() const noexcept { return m_error_code; }
private:
    StepReport(StepResult result, std::uint64_t count, std::error_code ec) noexcept :
        m_result(result), m_count(count), m_error_code(ec) {}
private:
    StepResult m_result = StepResult::eIdle;
    std::uint64_t m_count = 0;
    std::error_code m_error_code {};
};

} // namespace lcf::async
