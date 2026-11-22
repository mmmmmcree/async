#pragma once

#include <async/config/macros.h>
#include <async/core/operation/SpawnHandle.h>
#include <async/core/service/ServiceHandle.h>
#include <async/core/driver/declarations/concepts.h>

LCF_ASYNC_EXPORT
namespace lcf::async {

namespace details {

template <typename Service>
concept service_start_with_spawn_c = requires(Service & service, ServiceHandle handle, SpawnHandle spawn) {
    { service.start(handle, spawn) } noexcept -> std::same_as<std::error_code>;
};

} // namespace details

template <typename Service>
concept service_c = driver_c<Service> and requires(Service & service) {
    { service.requestStop() } noexcept -> std::same_as<void>;
} and (details::service_start_with_spawn_c<Service> or requires(Service & service, ServiceHandle handle) {
    { service.start(handle) } noexcept -> std::same_as<std::error_code>;
});

} // namespace lcf::async
