#pragma once

#include <async/config/execution_provider.h>

// The standard places blocking consumers in this_thread, not execution.
LCF_ASYNC_EXPORT
namespace lcf::async::this_thread {

#if LCF_ASYNC_USE_STD_EXECUTION
using std::this_thread::sync_wait;
using std::this_thread::sync_wait_with_variant;
#else
using stde::sync_wait;
using stde::sync_wait_with_variant;
#endif

} // namespace lcf::async::this_thread
