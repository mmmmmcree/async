#pragma once

#include <async/config/macros.h>
#include <async/runtime/declarations/concepts.h>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <wait_queryable_c... WaitQueryables>
requires (sizeof...(WaitQueryables) > 0)
bool can_wait(const WaitQueryables &... wait_queryables) noexcept { return (... and wait_queryables.canWait()); }

} // namespace lcf::async
