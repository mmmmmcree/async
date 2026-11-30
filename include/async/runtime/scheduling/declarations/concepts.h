#pragma once

#include <async/config/macros.h>
#include <async/core/declarations/concepts.h>
#include <async/core/sink/declarations/concepts.h>
#include <async/execution/scope.h>
#include <async/protocol.h>
#include <async/runtime/scheduling/declarations/enums.h>

#include <concepts>
#include <cstdint>
#include <system_error>
#include <type_traits>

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

template <typename Record>
concept timed_scheduling_record_c = work_record_c<Record> and requires(
    Record & record, const Record & const_record, typename Record::clock_t::time_point deadline) {
    typename Record::clock_t;
    { const_record.getDeadline() } noexcept -> std::same_as<typename Record::clock_t::time_point>;
    { record.setDeadline(deadline) } noexcept -> std::same_as<void>;
};

template <typename Sink>
concept scheduling_sink_c = rejecting_sink_c<Sink>
    and scheduling_record_c<typename Sink::value_t>;

template <typename Submitter, typename Record>
concept record_submitter_c = scheduling_record_c<Record> and requires(Submitter & submitter, Record & record) {
    { submitter.submit(record) } noexcept -> std::same_as<std::error_code>;
};

template <typename Scheduler>
concept record_scheduler_c = scheduler_c<Scheduler>
    and requires {
        typename Scheduler::record_t;
        typename Scheduler::executable_t;
    }
    and record_submitter_c<Scheduler, typename Scheduler::record_t>;

template <typename Scheduler>
concept optional_record_scheduler_c = std::is_void_v<Scheduler> or record_scheduler_c<Scheduler>;

template <typename Backend>
concept timed_backend_c = requires(
    Backend & backend,
    typename Backend::record_t & record,
    const exec::never_stop_token & stop_token) {
    typename Backend::record_t;
    typename Backend::clock_t;
    requires timed_scheduling_record_c<typename Backend::record_t>;
    { backend.schedule(record, stop_token) } noexcept -> std::same_as<std::error_code>;
    { backend.cancel(record) } noexcept -> std::same_as<bool>;
};

} // namespace lcf::async
