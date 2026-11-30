#pragma once

#include <async/config/execution_provider.h>

LCF_ASYNC_EXPORT
namespace lcf::async::exec {

using stde::scope_token;
using stde::scope_association;
using stde::counting_scope;
using stde::simple_counting_scope;
using stde::spawn;
using stde::spawn_future;
using stde::associate;

using stde::inplace_stop_source;
using stde::inplace_stop_token;
using stde::inplace_stop_callback;
using stde::never_stop_token;
using stde::stop_callback_for_t;
using stde::unstoppable_token;

} // namespace lcf::async::exec
