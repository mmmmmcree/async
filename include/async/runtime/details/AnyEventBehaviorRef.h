#pragma once

#include <async/runtime/declarations/concepts.h>

#include <concepts>
#include <memory>
#include <type_traits>

namespace lcf::async::details {

class AnyEventBehaviorRef
{
public:
    ~AnyEventBehaviorRef() noexcept = default;
    AnyEventBehaviorRef() = delete;
    template <event_behavior_c Behavior>
    requires (not std::same_as<std::remove_cv_t<Behavior>, AnyEventBehaviorRef>) and (not std::is_const_v<Behavior>)
    explicit AnyEventBehaviorRef(Behavior & behavior) noexcept :
        m_behavior_p(std::addressof(behavior)),
        m_start_f([](void * behavior_p, EventBehaviorHandle behavior_handle) noexcept {
            auto & event_behavior = *static_cast<Behavior *>(behavior_p);
            if constexpr (event_behavior_start_c<Behavior, EventBehaviorHandle>) {
                return event_behavior.start(behavior_handle);
            } else {
                return event_behavior.start();
            }
        }),
        m_drive_f([](void * behavior_p, EventBehaviorHandle behavior_handle, OperationSpawnHandle spawn_handle) noexcept {
            auto & event_behavior = *static_cast<Behavior *>(behavior_p);
            if constexpr (event_behavior_drive_c<Behavior, EventBehaviorHandle, OperationSpawnHandle>) {
                return event_behavior.driveOne(behavior_handle, spawn_handle);
            } else if constexpr (event_behavior_drive_c<Behavior, EventBehaviorHandle>) {
                return event_behavior.driveOne(behavior_handle);
            } else if constexpr (event_behavior_drive_c<Behavior, OperationSpawnHandle>) {
                return event_behavior.driveOne(spawn_handle);
            } else {
                return event_behavior.driveOne();
            }
        }),
        m_stop_f([](void * behavior_p, EventBehaviorHandle behavior_handle) noexcept {
            auto & event_behavior = *static_cast<Behavior *>(behavior_p);
            if constexpr (event_behavior_stop_c<Behavior, EventBehaviorHandle>) {
                event_behavior.requestStop(behavior_handle);
            } else if constexpr (event_behavior_stop_c<Behavior>) {
                event_behavior.requestStop();
            } else {
                behavior_handle.notifyStopped();
            }
        }) {}
    AnyEventBehaviorRef(const AnyEventBehaviorRef &) noexcept = default;
    AnyEventBehaviorRef(AnyEventBehaviorRef &&) noexcept = default;
    AnyEventBehaviorRef & operator=(const AnyEventBehaviorRef &) noexcept = default;
    AnyEventBehaviorRef & operator=(AnyEventBehaviorRef &&) noexcept = default;
    bool operator==(const AnyEventBehaviorRef & other) const noexcept { return m_behavior_p == other.m_behavior_p; }
public:
    std::error_code start(EventBehaviorHandle behavior_handle) noexcept { return m_start_f(m_behavior_p, behavior_handle); }
    StepReport driveOne(EventBehaviorHandle behavior_handle, OperationSpawnHandle spawn_handle = {}) noexcept
    { return m_drive_f(m_behavior_p, behavior_handle, spawn_handle); }
    void requestStop(EventBehaviorHandle behavior_handle) noexcept { m_stop_f(m_behavior_p, behavior_handle); }
private:
    void * m_behavior_p;
    std::error_code (*m_start_f)(void *, EventBehaviorHandle) noexcept;
    StepReport (*m_drive_f)(void *, EventBehaviorHandle, OperationSpawnHandle) noexcept;
    void (*m_stop_f)(void *, EventBehaviorHandle) noexcept;
};

} // namespace lcf::async::details
