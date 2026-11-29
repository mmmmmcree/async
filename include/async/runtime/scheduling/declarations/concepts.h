#pragma once

#include <async/config/macros.h>
#include <async/core/declarations/concepts.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <concepts>
#include <cstdint>
#include <system_error>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Record>
concept scheduling_record_c = work_record_c<Record> and requires(
    Record & record, const Record & const_record, std::uint32_t index, Priority priority) {
    { const_record.getSchedulerIndex() } noexcept -> std::same_as<std::uint32_t>;
    { const_record.getPriority() } noexcept -> std::same_as<Priority>;
    { record.setSchedulerIndex(index) } noexcept -> std::same_as<void>;
    { record.setPriority(priority) } noexcept -> std::same_as<void>;
};

template <typename Submitter, typename Record>
concept record_submitter_c = scheduling_record_c<Record> and requires(Submitter & submitter, Record & record) {
    { submitter.submit(record) } noexcept -> std::same_as<std::error_code>;
};

} // namespace lcf::async
