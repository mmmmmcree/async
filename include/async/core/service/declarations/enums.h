#pragma once

#include <async/config/macros.h>

#include <cstdint>

LCF_ASYNC_EXPORT
namespace lcf::async {

enum class ServiceExecution : std::uint8_t { eOwner, eShared };

enum class ServiceSignal { eReady, eStopped };

} // namespace lcf::async
