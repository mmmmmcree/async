#pragma once

#include <async/config/macros.h>
#include <async/protocol.h>

#include <concepts>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async::exec::ext {

struct now_t
{
    template <typename Scheduler>
    requires requires(const Scheduler & scheduler) {
        { scheduler.now() } noexcept;
    }
    constexpr auto operator()(const Scheduler & scheduler) const noexcept
    { return scheduler.now(); }
};

struct schedule_at_t
{
    template <typename Scheduler, typename TimePoint>
    requires requires(Scheduler && scheduler, TimePoint && deadline) {
        { std::forward<Scheduler>(scheduler).schedule_at(std::forward<TimePoint>(deadline)) } -> sender_c;
    }
    constexpr auto operator()(Scheduler && scheduler, TimePoint && deadline) const
        noexcept(noexcept(std::forward<Scheduler>(scheduler).schedule_at(std::forward<TimePoint>(deadline))))
    { return std::forward<Scheduler>(scheduler).schedule_at(std::forward<TimePoint>(deadline)); }
};

struct schedule_after_t
{
    template <typename Scheduler, typename Duration>
    requires requires(Scheduler && scheduler, Duration && delay) {
        { std::forward<Scheduler>(scheduler).schedule_after(std::forward<Duration>(delay)) } -> sender_c;
    }
    constexpr auto operator()(Scheduler && scheduler, Duration && delay) const
        noexcept(noexcept(std::forward<Scheduler>(scheduler).schedule_after(std::forward<Duration>(delay))))
    { return std::forward<Scheduler>(scheduler).schedule_after(std::forward<Duration>(delay)); }
};

inline constexpr now_t now {};
inline constexpr schedule_at_t schedule_at {};
inline constexpr schedule_after_t schedule_after {};

template <typename Scheduler>
concept timed_scheduler_c = scheduler_c<Scheduler>
    and requires(const Scheduler & scheduler) {
        typename Scheduler::clock_t;
        { ext::now(scheduler) } noexcept -> std::same_as<typename Scheduler::clock_t::time_point>;
        { ext::schedule_at(scheduler, typename Scheduler::clock_t::time_point {}) } -> sender_c;
        { ext::schedule_after(scheduler, typename Scheduler::clock_t::duration {}) } -> sender_c;
    };

} // namespace lcf::async::exec::ext
