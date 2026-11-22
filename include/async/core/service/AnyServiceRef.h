#pragma once

#include <async/config/macros.h>
#include <async/core/service/declarations/concepts.h>

#include <memory>

LCF_ASYNC_EXPORT
namespace lcf::async {

class AnyServiceRef
{
public:
    ~AnyServiceRef() noexcept = default;
    AnyServiceRef() = delete;
    template <service_c Service>
    requires (not std::same_as<Service, AnyServiceRef>)
    explicit AnyServiceRef(Service & service) noexcept : m_service_p(std::addressof(service)),
        m_start_f([](void * p, ServiceHandle handle, SpawnHandle spawn) noexcept {
            auto & service = *static_cast<Service *>(p);
            if constexpr (details::service_start_with_spawn_c<Service>) { return service.start(handle, spawn); }
            else { return service.start(handle); }
        }),
        m_drive_f([](void * p) noexcept { return static_cast<Service *>(p)->driveOne(); }),
        m_stop_f([](void * p) noexcept { static_cast<Service *>(p)->requestStop(); }) {}
    AnyServiceRef(const AnyServiceRef &) noexcept = default;
    AnyServiceRef(AnyServiceRef &&) noexcept = default;
    AnyServiceRef & operator=(const AnyServiceRef &) noexcept = default;
    AnyServiceRef & operator=(AnyServiceRef &&) noexcept = default;
    bool operator==(const AnyServiceRef & other) const noexcept { return m_service_p == other.m_service_p; }
public:
    std::error_code start(ServiceHandle handle, SpawnHandle spawn = {}) noexcept { return m_start_f(m_service_p, handle, spawn); }
    std::error_code driveOne() noexcept { return m_drive_f(m_service_p); }
    void requestStop() noexcept { m_stop_f(m_service_p); }
private:
    void * m_service_p;
    std::error_code (*m_start_f)(void *, ServiceHandle, SpawnHandle) noexcept;
    std::error_code (*m_drive_f)(void *) noexcept;
    void (*m_stop_f)(void *) noexcept;
};

} // namespace lcf::async
