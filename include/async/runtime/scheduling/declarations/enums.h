#pragma once

#include <async/config/macros.h>

#include <array>
#include <cstddef>
#include <cstdint>

LCF_ASYNC_EXPORT
namespace lcf::async {

enum class Priority : std::uint8_t { eHigh, eNormal, eLow };

namespace details {

// Context stores priority bands in enum order.
inline constexpr std::array k_priorities {Priority::eHigh, Priority::eNormal, Priority::eLow};

constexpr std::size_t priority_index(Priority priority) noexcept
{
    switch (priority) {
        case Priority::eHigh: return 0;
        case Priority::eNormal: return 1;
        case Priority::eLow: return 2;
    }
    return 1;
}

} // namespace details

inline constexpr std::size_t k_priority_count = details::k_priorities.size();

} // namespace lcf::async
