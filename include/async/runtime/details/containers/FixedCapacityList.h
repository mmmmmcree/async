#pragma once

#include <async/core/declarations/constructible.h>

#include <cassert>
#include <concepts>
#include <cstddef>
#include <memory>
#include <memory_resource>
#include <span>
#include <type_traits>
#include <utility>

namespace lcf::async::details {

template <std::destructible Value>
class FixedCapacityList
{
public:
    using value_type = Value;
    using allocator_type = std::pmr::polymorphic_allocator<Value>;
    using size_type = std::size_t;
    using iterator = typename std::span<Value>::iterator;
    using const_iterator = typename std::span<const Value>::iterator;
public:
    ~FixedCapacityList() noexcept { this->releaseStorage(); }
    FixedCapacityList() noexcept = default;
    FixedCapacityList(size_type capacity, allocator_type allocator) :
        m_resource_p(allocator.resource()), m_capacity(capacity)
    {
        if (capacity != 0) { m_elements = {allocator.allocate(capacity), size_type {0}}; }
    }
    FixedCapacityList(const FixedCapacityList &) = delete;
    FixedCapacityList(FixedCapacityList && other) noexcept :
        m_resource_p(other.m_resource_p),
        m_elements(std::exchange(other.m_elements, {})),
        m_capacity(std::exchange(other.m_capacity, 0)) {}
    FixedCapacityList & operator=(const FixedCapacityList &) = delete;
    FixedCapacityList & operator=(FixedCapacityList && other) noexcept
    {
        if (this == &other) { return *this; }
        this->releaseStorage();
        m_resource_p = other.m_resource_p;
        m_elements = std::exchange(other.m_elements, {});
        m_capacity = std::exchange(other.m_capacity, 0);
        return *this;
    }
public:
    Value & operator[](size_type index) noexcept { assert(index < this->size()); return m_elements[index]; }
    const Value & operator[](size_type index) const noexcept { assert(index < this->size()); return m_elements[index]; }
    Value & front() noexcept { assert(not this->empty()); return (*this)[0]; }
    const Value & front() const noexcept { assert(not this->empty()); return (*this)[0]; }
    Value * data() noexcept { return m_elements.data(); }
    const Value * data() const noexcept { return m_elements.data(); }
    iterator begin() noexcept { return m_elements.begin(); }
    const_iterator begin() const noexcept { return std::span<const Value> {m_elements}.begin(); }
    iterator end() noexcept { return m_elements.end(); }
    const_iterator end() const noexcept { return std::span<const Value> {m_elements}.end(); }
    bool empty() const noexcept { return m_elements.empty(); }
    size_type size() const noexcept { return m_elements.size(); }
    size_type capacity() const noexcept { return m_capacity; }
public:
    template <typename... Arguments>
    requires std::constructible_from<Value, Arguments...>
    Value & emplace_back(Arguments &&... arguments) noexcept(nothrow_constructible_from_c<Value, Arguments...>)
    {
        assert(this->size() < m_capacity);
        auto * value_p = std::construct_at(this->data() + this->size(), std::forward<Arguments>(arguments)...);
        m_elements = {this->data(), this->size() + 1};
        return *value_p;
    }
    void pop_back() noexcept
    {
        assert(not this->empty());
        const size_type new_size = this->size() - 1;
        m_elements = m_elements.first(new_size);
        if constexpr (not std::is_trivially_destructible_v<Value>) { std::destroy_at(this->data() + new_size); }
    }
    void clear() noexcept
    {
        if constexpr (std::is_trivially_destructible_v<Value>) { m_elements = m_elements.first(0); }
        else { while (not this->empty()) { this->pop_back(); } }
    }
private:
    void releaseStorage() noexcept
    {
        this->clear();
        if (this->data()) { allocator_type {m_resource_p}.deallocate(this->data(), m_capacity); }
    }
private:
    std::pmr::memory_resource * m_resource_p = std::pmr::null_memory_resource();
    std::span<Value> m_elements;
    size_type m_capacity = 0;
};

} // namespace lcf::async::details
