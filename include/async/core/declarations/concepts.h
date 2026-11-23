#pragma once

#include <async/core/executable/declarations/concepts.h>
#include <async/queue/declarations/concepts.h>

#include <concepts>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Record>
concept work_record_c = requires(Record & record) {
    typename Record::executable_t;
    requires executable_c<typename Record::executable_t>;
    { record.getExecutable() } noexcept -> std::same_as<typename Record::executable_t &>;
};

template <typename Queue>
concept work_queue_c = value_queue_c<Queue> and executable_c<typename Queue::value_t>;

template <typename Queue>
concept waiting_work_queue_c = work_queue_c<Queue> and requires(Queue & queue) {
    { queue.waitPop() } noexcept -> std::same_as<typename Queue::value_t *>;
};

template <typename Queue>
concept stoppable_work_queue_c = waiting_work_queue_c<Queue> and requires(Queue & queue) {
    { queue.requestStop() } noexcept -> std::same_as<void>;
};

} // namespace lcf::async
