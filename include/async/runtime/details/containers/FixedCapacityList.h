#pragma once

#include <async/core/declarations/constructible.h>

#include <cassert>
#include <concepts>
#include <cstddef>
#include <memory>
#include <memory_resource>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <std::destructible Value>
class FixedCapacityList
{
public:
    using value_type = Value;
    using size_type = std::size_t;
    using iterator = Value *;
    using const_iterator = const Value *;
public:
    ~FixedCapacityList() noexcept
    {
        if constexpr (not std::is_trivially_destructible_v<Value>) {
            for (size_type index = m_size; index > 0; --index) { std::destroy_at(m_data_p + (index - 1)); }
        }
        if (m_data_p) { std::pmr::polymorphic_allocator<Value> {m_resource_p}.deallocate(m_data_p, m_capacity); }
    }
    FixedCapacityList() = delete;
    FixedCapacityList(size_type capacity, std::pmr::memory_resource & resource) :
        m_resource_p(std::addressof(resource)), m_capacity(capacity)
    {
        if (capacity != 0) { m_data_p = std::pmr::polymorphic_allocator<Value> {m_resource_p}.allocate(capacity); }
    }
    FixedCapacityList(const FixedCapacityList &) = delete;
    FixedCapacityList(FixedCapacityList &&) = delete;
    FixedCapacityList & operator=(const FixedCapacityList &) = delete;
    FixedCapacityList & operator=(FixedCapacityList &&) = delete;
public:
    Value & operator[](size_type index) noexcept { return m_data_p[index]; }
    Value & front() noexcept { return m_data_p[0]; }
    const Value & front() const noexcept { return m_data_p[0]; }
    Value * data() noexcept { return m_data_p; }
    const Value * data() const noexcept { return m_data_p; }
    iterator begin() noexcept { return m_data_p; }
    const_iterator begin() const noexcept { return m_data_p; }
    iterator end() noexcept { return m_data_p + m_size; }
    const_iterator end() const noexcept { return m_data_p + m_size; }
    bool empty() const noexcept { return m_size == 0; }
    size_type size() const noexcept { return m_size; }
    size_type capacity() const noexcept { return m_capacity; }
    template <typename... Arguments>
    requires std::constructible_from<Value, Arguments...>
    Value & emplace_back(Arguments &&... arguments) noexcept(nothrow_constructible_from_c<Value, Arguments...>)
    {
        assert(m_size < m_capacity);
        Value * const value_p = std::construct_at(m_data_p + m_size, std::forward<Arguments>(arguments)...);
        ++m_size;
        return *value_p;
    }
private:
    std::pmr::memory_resource * m_resource_p;
    Value * m_data_p = nullptr;
    size_type m_size = 0;
    size_type m_capacity = 0;
};

} // namespace lcf::async::details
