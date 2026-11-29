#pragma once

#include <async/config/macros.h>
#include <async/runtime/declarations/concepts.h>

#include <cstddef>
#include <memory>
#include <tuple>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <guardable_context_c... Contexts>
requires (sizeof...(Contexts) > 0)
class ContextGuard
{
public:
    ~ContextGuard() noexcept { this->drainContexts(); }
    ContextGuard() = delete;
    explicit ContextGuard(Contexts &... contexts) noexcept : m_contexts(std::addressof(contexts)...) {}
    ContextGuard(const ContextGuard &) = delete;
    ContextGuard(ContextGuard &&) = delete;
    ContextGuard & operator=(const ContextGuard &) = delete;
    ContextGuard & operator=(ContextGuard &&) = delete;
public:
    bool isIdle() const noexcept { return std::apply([](const Contexts *... contexts) noexcept { return (... and contexts->isIdle()); }, m_contexts); }
    bool isStopped() const noexcept { return std::apply([](const Contexts *... contexts) noexcept { return (... and contexts->isStopped()); }, m_contexts); }
    bool isRunning() const noexcept { return not this->isIdle() and not this->isStopped(); }
    void requestStop() noexcept { std::apply([](Contexts *... contexts) noexcept { (contexts->requestStop(), ...); }, m_contexts); }
private:
    void drainContexts() noexcept
    {
        [this]<std::size_t... indices>(std::index_sequence<indices...>) noexcept {
            auto drain_one = [](auto * context_p) noexcept {
                if (context_p->isStopped()) { return; }
                context_p->requestStop();
                (void)context_p->drain();
            };
            (drain_one(std::get<sizeof...(Contexts) - 1 - indices>(m_contexts)), ...);
        }(std::make_index_sequence<sizeof...(Contexts)> {});
    }
private:
    std::tuple<Contexts *...> m_contexts;
};

template <guardable_context_c... Contexts>
ContextGuard(Contexts &...) -> ContextGuard<Contexts...>;

} // namespace lcf::async
