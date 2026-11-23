#pragma once

#include <async/config/macros.h>

#include <concepts>
#include <memory>

LCF_ASYNC_EXPORT
namespace lcf::async {

// The borrowed wake target must outlive both contexts. Its wake() publishes a
// pending signal without blocking or calling either context back.
class WakeHandle
{
public:
    WakeHandle() noexcept = default;
    template <typename Target>
    requires (not std::same_as<Target, WakeHandle>) and requires(Target & target) {
        { target.wake() } noexcept -> std::same_as<void>;
    }
    explicit WakeHandle(Target & target) noexcept : m_target_p(std::addressof(target)),
        m_wake_f([](void * p) noexcept { static_cast<Target *>(p)->wake(); }) {}
public:
    void wake() const noexcept { if (m_wake_f) { m_wake_f(m_target_p); } }
private:
    void * m_target_p = nullptr;
    void (*m_wake_f)(void *) noexcept = nullptr;
};

} // namespace lcf::async
