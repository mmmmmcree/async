#pragma once

#include <async/config/execution_provider.h>

#include <concepts>
#include <type_traits>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async::exec {

using stde::connect_t;
using stde::connect;
using stde::connect_result_t;
using stde::schedule_t;
using stde::schedule;
using stde::schedule_result_t;

using stde::set_value_t;
using stde::set_value;
using stde::set_error_t;
using stde::set_error;
using stde::set_stopped_t;
using stde::set_stopped;

namespace details {

struct consuming_operation_t {};

} // namespace details

struct start_t
{
    template <typename Operation>
    requires requires(Operation & operation) { stde::start(operation); }
    constexpr void operator()(Operation & operation) const noexcept { stde::start(operation); }
    template <typename Operation>
    requires (not std::is_lvalue_reference_v<Operation>) and requires(Operation && operation) {
        requires std::same_as<typename std::remove_cvref_t<Operation>::consuming_operation_concept, details::consuming_operation_t>;
        { std::forward<Operation>(operation).start() } noexcept -> std::same_as<void>;
    }
    constexpr void operator()(Operation && operation) const noexcept { std::forward<Operation>(operation).start(); }
};

inline constexpr start_t start {};

} // namespace lcf::async::exec
