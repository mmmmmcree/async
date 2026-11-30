#pragma once

#include <async/config/macros.h>
#include <async/protocols/sender.h>
#include <async/protocols/receiver.h>
#include <async/protocols/operation_state.h>
#include <async/protocols/scheduler.h>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Type>
concept sender_c = protocols::sender<Type>;

template <typename Type, typename... Env>
concept sender_in_c = protocols::sender_in<Type, Env...>;

template <typename Type>
concept receiver_c = protocols::receiver<Type>;

template <typename Type>
concept scheduler_c = protocols::scheduler<Type>;

template <typename Type>
concept operation_state_c = protocols::operation_state<Type>;

template <typename Receiver, typename Completions>
concept receiver_of_c = protocols::receiver_of<Receiver, Completions>;

} // namespace lcf::async
