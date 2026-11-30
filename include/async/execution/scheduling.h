#pragma once

#include <async/config/execution_provider.h>

LCF_ASYNC_EXPORT
namespace lcf::async::exec {

using stde::starts_on;
using stde::continues_on;
using stde::schedule_from;
using stde::on;
using stde::inline_scheduler;
using stde::run_loop;

} // namespace lcf::async::exec
