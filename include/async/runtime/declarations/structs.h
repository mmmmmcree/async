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
        const auto alignment = right.m_alignment;
        const auto padding = (alignment - m_size_in_bytes % alignment) % alignment;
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
    void * m_source_p;
    std::error_code (*m_poll_f)(void *) noexcept;
};

struct SchedulerTargetBinding
{
    bool m_is_shared;
    std::uint32_t m_port_index;
};

struct ContextStorageRequirements
{
    std::size_t m_runtime_size_in_bytes = 0;
    std::size_t m_runtime_alignment = 1;
    std::size_t m_workers_size_in_bytes = 0;
    std::size_t m_workers_alignment = 1;
};

} // namespace lcf::async
