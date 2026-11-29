#pragma once

#include <async/core/driver/declarations/structs.h>

#include <cstddef>
#include <limits>

namespace lcf::async {

class EventBehaviorHandle;

namespace details {

struct EventSourceRegistration
{
    static constexpr std::size_t k_unbound_behavior = std::numeric_limits<std::size_t>::max();

    StepReport driveOne(const EventBehaviorHandle * behavior_handle_p = nullptr) const noexcept
    { return m_poll_f(m_source_p, behavior_handle_p); }

    void * m_source_p = nullptr;
    StepReport (*m_poll_f)(void *, const EventBehaviorHandle *) noexcept = nullptr;
    std::size_t m_behavior_index = k_unbound_behavior;
};

} // namespace details

} // namespace lcf::async
