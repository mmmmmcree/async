#pragma once

#include <async/config/macros.h>

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

enum class Priority : std::uint8_t { eHigh, eNormal, eLow };

namespace details {

// Context stores priority bands in enum order.
inline constexpr std::array k_priorities {Priority::eHigh, Priority::eNormal, Priority::eLow};

constexpr std::size_t priority_index(Priority priority) noexcept
{
    const auto index = static_cast<std::size_t>(std::to_underlying(priority));
    assert(index < k_priorities.size());
    return index;
}

} // namespace details

inline constexpr std::size_t k_priority_count = details::k_priorities.size();

} // namespace lcf::async
