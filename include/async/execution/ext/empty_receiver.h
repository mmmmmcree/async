#pragma once

#include <async/config/macros.h>
#include <async/protocols/receiver.h>

LCF_ASYNC_EXPORT
namespace lcf::async::exec::ext {

struct empty_receiver
{
    using receiver_concept = protocols::receiver_t;

    template <typename... Values>
    constexpr void set_value(Values &&...) && noexcept {}
    template <typename Error>
    constexpr void set_error(Error &&) && noexcept {}
    constexpr void set_stopped() && noexcept {}
};

} // namespace lcf::async::exec::ext
