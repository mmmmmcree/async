#pragma once

#include <async/config/macros.h>

#include <concepts>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Wakeable>
concept wakeable_c = requires(Wakeable & wakeable) {
    { wakeable.wake() } noexcept -> std::same_as<void>;
};

} // namespace lcf::async
