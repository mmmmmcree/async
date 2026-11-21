#pragma once

#include <async/config/macros.h>

#include <algorithm>
#include <cstddef>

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

} // namespace lcf::async
