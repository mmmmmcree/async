#pragma once

#include <async/config/macros.h>
#include <async/queue/declarations/concepts.h>

#include <cassert>
#include <functional>
#include <memory>
#include <type_traits>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async::queue::intrusive {

template <typename Node>
class PairingHeapLink
{
    template <typename OtherNode, typename Compare>
    requires ordered_link_node_c<OtherNode, PairingHeapLink<OtherNode>> and ordered_compare_c<Compare, OtherNode>
    friend class PairingHeap;
public:
    ~PairingHeapLink() noexcept = default;
    PairingHeapLink() noexcept = default;
    PairingHeapLink(const PairingHeapLink &) = delete;
    PairingHeapLink(PairingHeapLink &&) = delete;
    PairingHeapLink & operator=(const PairingHeapLink &) = delete;
    PairingHeapLink & operator=(PairingHeapLink &&) = delete;
private:
    void reset() noexcept
    {
        m_child_p = nullptr;
        m_sibling_p = nullptr;
        m_prev_p = nullptr;
    }
private:
    Node * m_child_p = nullptr;
    Node * m_sibling_p = nullptr;
    Node * m_prev_p = nullptr;
};

template <typename Node, typename Compare = std::less<>>
requires ordered_link_node_c<Node, PairingHeapLink<Node>> and ordered_compare_c<Compare, Node>
class PairingHeap
{
    using Link = PairingHeapLink<Node>;
public:
    using value_t = Node;
    using link_t = Link;
private:
    static Link & link(Node * node_p) noexcept { return node_p->getOrderedLink(); }
    static const Link & link(const Node & node) noexcept { return node.getOrderedLink(); }
public:
    ~PairingHeap() noexcept { this->clear(); }
    PairingHeap() noexcept(std::is_nothrow_default_constructible_v<Compare>) = default;
    explicit PairingHeap(Compare compare) noexcept : m_compare(std::move(compare)) {}
    PairingHeap(const PairingHeap &) = delete;
    PairingHeap(PairingHeap && other) noexcept :
        m_root_p(std::exchange(other.m_root_p, nullptr)), m_compare(std::move(other.m_compare)) {}
    PairingHeap & operator=(const PairingHeap &) = delete;
    PairingHeap & operator=(PairingHeap && other) noexcept
    {
        if (this == std::addressof(other)) { return *this; }
        this->clear();
        m_root_p = std::exchange(other.m_root_p, nullptr);
        m_compare = std::move(other.m_compare);
        return *this;
    }
public:
    bool isEmpty() const noexcept { return m_root_p == nullptr; }
    Node * top() const noexcept { return m_root_p; }
    bool isLinked(const Node & node) const noexcept
    { return link(node).m_prev_p != nullptr or m_root_p == std::addressof(node); }
    void push(Node & node) noexcept
    {
        assert(not this->isLinked(node));
        Node * const node_p = std::addressof(node);
        link(node_p).reset();
        m_root_p = m_root_p ? this->meld(m_root_p, node_p) : node_p;
    }
    Node * pop() noexcept
    {
        if (not m_root_p) { return nullptr; }
        Node * const top_p = m_root_p;
        Node * const child_p = link(top_p).m_child_p;
        link(top_p).reset();
        m_root_p = this->mergePairs(child_p);
        return top_p;
    }
    void erase(Node & node) noexcept
    {
        if (not this->isLinked(node)) { return; }
        Node * const node_p = std::addressof(node);
        if (node_p == m_root_p) { (void)this->pop(); return; }
        Node * const prev_p = link(node_p).m_prev_p;
        Node * const sibling_p = link(node_p).m_sibling_p;
        if (link(prev_p).m_child_p == node_p) { link(prev_p).m_child_p = sibling_p; }
        else { link(prev_p).m_sibling_p = sibling_p; }
        if (sibling_p) { link(sibling_p).m_prev_p = prev_p; }
        Node * const child_p = link(node_p).m_child_p;
        link(node_p).reset();
        if (child_p) {
            Node * const merged_p = this->mergePairs(child_p);
            m_root_p = this->meld(m_root_p, merged_p);
        }
    }
    void clear() noexcept
    {
        Node * stack_p = std::exchange(m_root_p, nullptr);
        if (stack_p) { link(stack_p).m_prev_p = nullptr; }
        while (stack_p) {
            Node * const curr_p = stack_p;
            stack_p = link(curr_p).m_prev_p;
            Node * const child_p = link(curr_p).m_child_p;
            Node * const sibling_p = link(curr_p).m_sibling_p;
            link(curr_p).reset();
            if (sibling_p) {
                link(sibling_p).m_prev_p = stack_p;
                stack_p = sibling_p;
            }
            if (child_p) {
                link(child_p).m_prev_p = stack_p;
                stack_p = child_p;
            }
        }
    }
private:
    Node * meld(Node * left_p, Node * right_p) const noexcept
    {
        if (m_compare(std::as_const(*right_p), std::as_const(*left_p))) { std::swap(left_p, right_p); }
        Link & left_link = link(left_p);
        Link & right_link = link(right_p);
        right_link.m_prev_p = left_p;
        right_link.m_sibling_p = left_link.m_child_p;
        if (left_link.m_child_p) { link(left_link.m_child_p).m_prev_p = right_p; }
        left_link.m_child_p = right_p;
        return left_p;
    }
    Node * mergePairs(Node * first_p) const noexcept
    {
        if (not first_p) { return nullptr; }
        Node * stack_p = nullptr;
        Node * curr_p = first_p;
        while (curr_p) {
            Node * const left_p = curr_p;
            Node * const right_p = link(left_p).m_sibling_p;
            link(left_p).m_prev_p = nullptr;
            link(left_p).m_sibling_p = nullptr;
            if (not right_p) {
                link(left_p).m_sibling_p = stack_p;
                stack_p = left_p;
                break;
            }
            curr_p = link(right_p).m_sibling_p;
            link(right_p).m_prev_p = nullptr;
            link(right_p).m_sibling_p = nullptr;
            Node * const merged_p = this->meld(left_p, right_p);
            link(merged_p).m_sibling_p = stack_p;
            stack_p = merged_p;
        }
        Node * result_p = stack_p;
        stack_p = link(result_p).m_sibling_p;
        link(result_p).m_sibling_p = nullptr;
        while (stack_p) {
            Node * const next_p = link(stack_p).m_sibling_p;
            link(stack_p).m_sibling_p = nullptr;
            result_p = this->meld(result_p, stack_p);
            stack_p = next_p;
        }
        return result_p;
    }
private:
    Node * m_root_p = nullptr;
    LCF_ASYNC_NO_UNIQUE_ADDRESS Compare m_compare {};
};

template <typename Node>
struct OrderedLinkFor<PairingHeap, Node>
{
    using type = PairingHeapLink<Node>;
};

} // namespace lcf::async::queue::intrusive
