#pragma once

#include <cstddef>
#include <memory>
#include <new>
#include <utility>

namespace lcf::async::exec::ext::details {

struct alignas(std::max_align_t) FrameBlock
{
    std::byte m_bytes[alignof(std::max_align_t)];
};

using FrameDeallocateFn = void (*)(void *, std::size_t) noexcept;

constexpr std::size_t frame_block_count(std::size_t bytes) noexcept
{ return (bytes + sizeof(FrameBlock) - 1) / sizeof(FrameBlock); }

inline void default_frame_deallocate(void * ptr, std::size_t size) noexcept
{
    ::operator delete(ptr, (frame_block_count(size) + frame_block_count(sizeof(FrameDeallocateFn))) * sizeof(FrameBlock));
}

template <typename ReboundAlloc>
struct AllocatorFrameFooter
{
    FrameDeallocateFn m_deallocate_f;
    ReboundAlloc m_allocator;

    static void deallocate(void * ptr, std::size_t size) noexcept
    {
        const std::size_t frame_blocks = frame_block_count(size);
        constexpr std::size_t footer_blocks = frame_block_count(sizeof(AllocatorFrameFooter));
        auto * const base_p = static_cast<FrameBlock *>(ptr);
        auto * const footer_p = reinterpret_cast<AllocatorFrameFooter *>(base_p + frame_blocks);
        ReboundAlloc allocator = std::move(footer_p->m_allocator);
        std::destroy_at(footer_p);
        std::allocator_traits<ReboundAlloc>::deallocate(allocator, base_p, frame_blocks + footer_blocks);
    }
};

struct FrameAllocatorBase
{
    static void * operator new(std::size_t size)
    {
        const std::size_t frame_blocks = frame_block_count(size);
        void * const ptr = ::operator new((frame_blocks + frame_block_count(sizeof(FrameDeallocateFn))) * sizeof(FrameBlock));
        *reinterpret_cast<FrameDeallocateFn *>(static_cast<FrameBlock *>(ptr) + frame_blocks) = &default_frame_deallocate;
        return ptr;
    }
    template <typename Alloc, typename... Args>
    static void * operator new(std::size_t size, std::allocator_arg_t, const Alloc & alloc, Args &&...)
    {
        using ReboundAlloc = typename std::allocator_traits<Alloc>::template rebind_alloc<FrameBlock>;
        using Footer = AllocatorFrameFooter<ReboundAlloc>;
        static_assert(alignof(Footer) <= alignof(FrameBlock), "Allocator alignment exceeds max_align_t");
        const std::size_t frame_blocks = frame_block_count(size);
        ReboundAlloc rebound {alloc};
        FrameBlock * const base_p = std::allocator_traits<ReboundAlloc>::allocate(
            rebound, frame_blocks + frame_block_count(sizeof(Footer)));
        std::construct_at(reinterpret_cast<Footer *>(base_p + frame_blocks), Footer {&Footer::deallocate, std::move(rebound)});
        return base_p;
    }
    template <typename Obj, typename Alloc, typename... Args>
    static void * operator new(std::size_t size, Obj &&, std::allocator_arg_t, const Alloc & alloc, Args &&...)
    { return operator new(size, std::allocator_arg, alloc); }
    static void operator delete(void * ptr, std::size_t size) noexcept
    { (*reinterpret_cast<FrameDeallocateFn *>(static_cast<FrameBlock *>(ptr) + frame_block_count(size)))(ptr, size); }
    template <typename Alloc, typename... Args>
    static void operator delete(void * ptr, std::size_t size, std::allocator_arg_t, const Alloc &, Args &&...) noexcept
    { operator delete(ptr, size); }
    template <typename Obj, typename Alloc, typename... Args>
    static void operator delete(void * ptr, std::size_t size, Obj &&, std::allocator_arg_t, const Alloc &, Args &&...) noexcept
    { operator delete(ptr, size); }
};

} // namespace lcf::async::exec::ext::details
