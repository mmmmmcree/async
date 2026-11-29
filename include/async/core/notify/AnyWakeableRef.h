#pragma once

#include <async/config/macros.h>
#include <async/core/notify/declarations/concepts.h>

#include <concepts>
#include <memory>
#include <type_traits>

LCF_ASYNC_EXPORT
namespace lcf::async::notify {

// The borrowed wake target must outlive every notifier using this reference.
// Its wake() publishes a pending wakeup without blocking or re-entering callers.
class AnyWakeableRef
{
public:
    ~AnyWakeableRef() noexcept = default;
    AnyWakeableRef() noexcept = default;
    template <wakeable_c Wakeable>
    requires (not std::same_as<std::remove_cv_t<Wakeable>, AnyWakeableRef>) and (not std::is_const_v<Wakeable>)
    explicit AnyWakeableRef(Wakeable & wakeable) noexcept : m_wakeable_p(std::addressof(wakeable)),
        m_wake_f([](void * wakeable_p) noexcept { static_cast<Wakeable *>(wakeable_p)->wake(); }) {}
    AnyWakeableRef(const AnyWakeableRef &) noexcept = default;
    AnyWakeableRef(AnyWakeableRef &&) noexcept = default;
    AnyWakeableRef & operator=(const AnyWakeableRef &) noexcept = default;
    AnyWakeableRef & operator=(AnyWakeableRef &&) noexcept = default;
public:
    explicit operator bool() const noexcept { return m_wake_f != nullptr; }
    void wake() const noexcept { if (m_wake_f) { m_wake_f(m_wakeable_p); } }
private:
    void * m_wakeable_p = nullptr;
    void (*m_wake_f)(void *) noexcept = nullptr;
};

} // namespace lcf::async::notify
