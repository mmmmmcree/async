#pragma once

#include <concepts>
#include <cstddef>
#include <functional>
#include <new>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

class InlineCompletionCallback
{
    static constexpr std::size_t k_storage_size = 4 * sizeof(void *);
    static constexpr std::size_t k_storage_align = alignof(std::max_align_t);

    struct VTable
    {
        void (*m_invoke_f)(void *) noexcept;
        void (*m_move_f)(void *, void *) noexcept;
        void (*m_destroy_f)(void *) noexcept;
    };

    template <typename Stored>
    static constexpr VTable k_vtable {
        [](void * storage_p) noexcept { std::invoke(*std::launder(static_cast<Stored *>(storage_p))); },
        [](void * target_p, void * source_p) noexcept {
            auto * const source_object_p = std::launder(static_cast<Stored *>(source_p));
            ::new (target_p) Stored(std::move(*source_object_p));
            source_object_p->~Stored();
        },
        [](void * storage_p) noexcept { std::launder(static_cast<Stored *>(storage_p))->~Stored(); }
    };
public:
    template <typename Callback>
    static constexpr bool k_fits = (not std::same_as<std::remove_cvref_t<Callback>, InlineCompletionCallback>)
        and sizeof(std::decay_t<Callback>) <= k_storage_size
        and alignof(std::decay_t<Callback>) <= k_storage_align
        and std::is_nothrow_constructible_v<std::decay_t<Callback>, Callback>
        and std::is_nothrow_move_constructible_v<std::decay_t<Callback>>
        and std::is_nothrow_invocable_v<std::decay_t<Callback> &>;
public:
    ~InlineCompletionCallback() noexcept
    {
        if (m_vtable_p) { m_vtable_p->m_destroy_f(m_storage); }
    }
    InlineCompletionCallback() noexcept = default;
    template <typename Callback>
    requires k_fits<Callback>
    explicit InlineCompletionCallback(Callback && callback) noexcept :
        m_vtable_p(&k_vtable<std::decay_t<Callback>>)
    {
        ::new (static_cast<void *>(m_storage)) std::decay_t<Callback>(std::forward<Callback>(callback));
    }
    InlineCompletionCallback(const InlineCompletionCallback &) = delete;
    InlineCompletionCallback(InlineCompletionCallback && other) noexcept :
        m_vtable_p(std::exchange(other.m_vtable_p, nullptr))
    {
        if (m_vtable_p) { m_vtable_p->m_move_f(m_storage, other.m_storage); }
    }
    InlineCompletionCallback & operator=(const InlineCompletionCallback &) = delete;
    InlineCompletionCallback & operator=(InlineCompletionCallback &&) = delete;
public:
    void operator()() noexcept
    {
        if (m_vtable_p) { m_vtable_p->m_invoke_f(m_storage); }
    }
private:
    alignas(k_storage_align) std::byte m_storage[k_storage_size];
    const VTable * m_vtable_p = nullptr;
};

} // namespace lcf::async::details
