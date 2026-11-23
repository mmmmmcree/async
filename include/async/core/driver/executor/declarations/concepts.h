#pragma once

#include <async/config/macros.h>
#include <async/core/driver/executor/declarations/structs.h>

#include <concepts>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Executor>
concept work_executor_c = requires(Executor & executor) {
    { executor.executeOne() } noexcept -> std::same_as<ExecutionReport>;
};

} // namespace lcf::async
