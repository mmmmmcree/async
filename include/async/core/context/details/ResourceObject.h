#pragma once

#include <memory>
#include <memory_resource>
#include <utility>

namespace lcf::async::details {

struct ResourceDeleter
{
    std::pmr::memory_resource * m_resource_p = nullptr;

    template <typename Value>
    void operator()(Value * value_p) const noexcept
    { std::pmr::polymorphic_allocator<> {m_resource_p}.delete_object(value_p); }
};

template <typename Value>
using ResourceObject = std::unique_ptr<Value, ResourceDeleter>;

template <typename Value, typename... Args>
ResourceObject<Value> make_resource_object(std::pmr::memory_resource & resource, Args &&... args)
{
    std::pmr::polymorphic_allocator<> allocator {&resource};
    return {allocator.new_object<Value>(std::forward<Args>(args)...), ResourceDeleter {&resource}};
}

} // namespace lcf::async::details
