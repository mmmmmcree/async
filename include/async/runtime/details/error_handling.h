#pragma once

#include <async/core/error.h>

#include <expected>
#include <new>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <typename Action>
auto try_to_expected(Action && action) noexcept -> std::expected<std::invoke_result_t<Action>, std::error_code>
{
    try {
        if constexpr (std::is_void_v<std::invoke_result_t<Action>>) { std::forward<Action>(action)(); return {}; }
        else { return std::forward<Action>(action)(); }
    } catch (const std::bad_alloc &) { return std::unexpected(std::make_error_code(std::errc::not_enough_memory)); }
    catch (const std::length_error &) { return std::unexpected(std::make_error_code(std::errc::value_too_large)); }
    catch (const std::system_error & error) { return std::unexpected(error.code() ? error.code() : errc::unexpected_exception); }
    catch (...) { return std::unexpected(errc::unexpected_exception); }
}

} // namespace lcf::async::details
