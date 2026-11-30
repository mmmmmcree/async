#pragma once

#include <async/config/execution_provider.h>

LCF_ASYNC_EXPORT
namespace lcf::async::exec {

using stde::then;
using stde::upon_error;
using stde::upon_stopped;
using stde::let_value;
using stde::let_error;
using stde::let_stopped;
using stde::stopped_as_optional;
using stde::stopped_as_error;
using stde::into_variant;
using stde::bulk;
using stde::bulk_chunked;
using stde::bulk_unchunked;
using stde::sequenced_policy;
using stde::parallel_policy;
using stde::parallel_unsequenced_policy;
using stde::unsequenced_policy;
using stde::seq;
using stde::par;
using stde::par_unseq;
using stde::unseq;

} // namespace lcf::async::exec
