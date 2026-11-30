#pragma once

#include <async/config/execution_provider.h>

LCF_ASYNC_EXPORT
namespace lcf::async::exec {

using stde::env;
using stde::prop;
using stde::read_env;
using stde::write_env;
using stde::get_env_t;
using stde::get_env;
using stde::env_of_t;
using stde::forwarding_query_t;
using stde::forwarding_query;
using stde::forward_progress_guarantee;
using stde::get_forward_progress_guarantee_t;
using stde::get_forward_progress_guarantee;
using stde::get_stop_token_t;
using stde::get_stop_token;
using stde::stop_token_of_t;
using stde::get_allocator_t;
using stde::get_allocator;
using stde::get_scheduler_t;
using stde::get_scheduler;
using stde::get_start_scheduler_t;
using stde::get_start_scheduler;
using stde::get_delegation_scheduler_t;
using stde::get_delegation_scheduler;
using stde::get_completion_scheduler_t;
using stde::get_completion_scheduler;
using stde::get_domain_t;
using stde::get_domain;
using stde::get_completion_domain_t;
using stde::get_completion_domain;
using stde::default_domain;

} // namespace lcf::async::exec
