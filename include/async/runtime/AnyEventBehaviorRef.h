#pragma once

#include <async/config/macros.h>
#include <async/runtime/declarations/concepts.h>

#include <memory>

LCF_ASYNC_EXPORT
namespace lcf::async {

class AnyEventBehaviorRef
{
public:
    ~AnyEventBehaviorRef() noexcept = default;
    AnyEventBehaviorRef() = delete;
    template <event_behavior_c Behavior>
    requires (not std::same_as<std::remove_cv_t<Behavior>, AnyEventBehaviorRef>) and (not std::is_const_v<Behavior>)
    explicit AnyEventBehaviorRef(Behavior & behavior) noexcept :
        m_behavior_p(std::addressof(behavior)),
        m_start_f([](void * behavior_p, EventBehaviorHandle behavior_handle, SpawnHandle spawn_handle) noexcept {
            auto & event_behavior = *static_cast<Behavior *>(behavior_p);
            if constexpr (details::event_behavior_start_c<Behavior, SpawnHandle>) { return event_behavior.start(behavior_handle, spawn_handle); }
            else { return event_behavior.start(behavior_handle); }
        }),
        m_drive_f([](void * behavior_p) noexcept { return static_cast<Behavior *>(behavior_p)->driveOne(); }),
        m_stop_f([](void * behavior_p) noexcept { static_cast<Behavior *>(behavior_p)->requestStop(); }) {}
    AnyEventBehaviorRef(const AnyEventBehaviorRef &) noexcept = default;
    AnyEventBehaviorRef(AnyEventBehaviorRef &&) noexcept = default;
    AnyEventBehaviorRef & operator=(const AnyEventBehaviorRef &) noexcept = default;
    AnyEventBehaviorRef & operator=(AnyEventBehaviorRef &&) noexcept = default;
    bool operator==(const AnyEventBehaviorRef & other) const noexcept { return m_behavior_p == other.m_behavior_p; }
public:
    std::error_code start(EventBehaviorHandle behavior_handle, SpawnHandle spawn_handle) noexcept
    { return m_start_f(m_behavior_p, behavior_handle, spawn_handle); }
    std::error_code driveOne() noexcept { return m_drive_f(m_behavior_p); }
    void requestStop() noexcept { m_stop_f(m_behavior_p); }
private:
    void * m_behavior_p;
    std::error_code (*m_start_f)(void *, EventBehaviorHandle, SpawnHandle) noexcept;
    std::error_code (*m_drive_f)(void *) noexcept;
    void (*m_stop_f)(void *) noexcept;
};

} // namespace lcf::async
