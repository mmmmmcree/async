#pragma once

#include <async/config/macros.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <system_error>

LCF_ASYNC_EXPORT
namespace lcf::async {

struct StorageRequirements
{
    template <typename Value>
    static constexpr StorageRequirements for_type(std::size_t count = 1) noexcept
    { return count ? StorageRequirements {sizeof(Value) * count, alignof(Value)} : StorageRequirements {}; }
    constexpr StorageRequirements & operator+=(StorageRequirements right) noexcept
    {
        if (right.m_size_in_bytes == 0) { return *this; }
        const std::size_t alignment = right.m_alignment;
        const std::size_t padding = (alignment - m_size_in_bytes % alignment) % alignment;
        m_size_in_bytes += padding + right.m_size_in_bytes;
        m_alignment = std::max(m_alignment, alignment);
        return *this;
    }

    std::size_t m_size_in_bytes = 0;
    std::size_t m_alignment = 1;
};

constexpr StorageRequirements operator+(StorageRequirements left, StorageRequirements right) noexcept { return left += right; }

struct EventSourceRegistration
{
    std::error_code driveOne() const noexcept { return m_poll_f(m_source_p); }

    void * m_source_p = nullptr;
    std::error_code (*m_poll_f)(void *) noexcept = nullptr;
};

struct SchedulerTargetBinding
{
    bool m_is_shared = false;
    std::uint32_t m_port_index = 0;
};

struct ContextStorageRequirements
{
    std::size_t m_runtime_size_in_bytes = 0;
    std::size_t m_runtime_alignment = 1;
    std::size_t m_workers_size_in_bytes = 0;
    std::size_t m_workers_alignment = 1;
};

} // namespace lcf::async
