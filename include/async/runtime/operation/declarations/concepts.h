#pragma once

#include <async/config/macros.h>
#include <async/protocol.h>
#include <async/runtime/operation/details/OperationReceiver.h>

#include <concepts>
#include <tuple>
#include <type_traits>

namespace lcf::async::details {

template <typename Pair>
concept operation_pair_c = requires {
    typename std::tuple_size<std::remove_cvref_t<Pair>>::type;
    requires std::tuple_size_v<std::remove_cvref_t<Pair>> == 2;
    typename std::tuple_element<0, std::remove_cvref_t<Pair>>::type;
    typename std::tuple_element<1, std::remove_cvref_t<Pair>>::type;
} and sender_c<std::tuple_element_t<0, std::remove_cvref_t<Pair>>>
    and receiver_c<std::remove_cvref_t<std::tuple_element_t<1, std::remove_cvref_t<Pair>>>>
    and protocols::sender_to<
        std::tuple_element_t<0, std::remove_cvref_t<Pair>>,
        OperationReceiver<std::remove_cvref_t<std::tuple_element_t<1, std::remove_cvref_t<Pair>>>>>;

} // namespace lcf::async::details

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Callback>
concept operation_completion_callback_c = std::constructible_from<std::decay_t<Callback>, Callback>
    and std::is_nothrow_move_constructible_v<std::decay_t<Callback>>
    and std::is_nothrow_invocable_v<std::decay_t<Callback> &>;

template <typename Factory, typename... Args>
concept operation_factory_c = std::invocable<Factory, Args...>
    and details::operation_pair_c<std::invoke_result_t<Factory, Args...>>;

} // namespace lcf::async
