#pragma once

#include <async/config/macros.h>
#include <async/queue/declarations/concepts.h>

#include <cassert>
#include <cstdint>
#include <functional>
#include <memory>
#include <type_traits>
#include <utility>

LCF_ASYNC_EXPORT
namespace lcf::async::queue::intrusive {

template <typename Node>
class RBTreeLink
{
    template <typename OtherNode, typename Compare>
    requires ordered_link_node_c<OtherNode, RBTreeLink<OtherNode>> and ordered_compare_c<Compare, OtherNode>
    friend class RBTree;
public:
    ~RBTreeLink() noexcept = default;
    RBTreeLink() noexcept = default;
    RBTreeLink(const RBTreeLink &) = delete;
    RBTreeLink(RBTreeLink &&) = delete;
    RBTreeLink & operator=(const RBTreeLink &) = delete;
    RBTreeLink & operator=(RBTreeLink &&) = delete;
private:
    static constexpr std::uintptr_t k_color_mask = std::uintptr_t {1};
    Node * getParent() const noexcept { return reinterpret_cast<Node *>(m_parent_color & ~k_color_mask); }
    bool isRed() const noexcept { return (m_parent_color & k_color_mask) != 0; }
    bool isBlack() const noexcept { return (m_parent_color & k_color_mask) == 0; }
    void setParent(Node * p) noexcept { m_parent_color = reinterpret_cast<std::uintptr_t>(p) | (m_parent_color & k_color_mask); }
    void setRed() noexcept { m_parent_color |= k_color_mask; }
    void setBlack() noexcept { m_parent_color &= ~k_color_mask; }
    void setParentAndRed(Node * p) noexcept { m_parent_color = reinterpret_cast<std::uintptr_t>(p) | k_color_mask; }
    void copyColorFrom(const RBTreeLink & other) noexcept
    { m_parent_color = (m_parent_color & ~k_color_mask) | (other.m_parent_color & k_color_mask); }
    void reset() noexcept { m_children_p[0] = nullptr; m_children_p[1] = nullptr; m_parent_color = 0; }
private:
    Node * m_children_p[2] {nullptr, nullptr};
    std::uintptr_t m_parent_color = 0;
};

template <typename Node, typename Compare = std::less<>>
requires ordered_link_node_c<Node, RBTreeLink<Node>> and ordered_compare_c<Compare, Node>
class RBTree
{
    using Link = RBTreeLink<Node>;
    static_assert(alignof(Node) >= 2, "RBTree nodes require at least 2-byte alignment for color tagging");
public:
    using value_t = Node;
    using link_t = Link;
public:
    ~RBTree() noexcept { this->clear(); }
    RBTree() noexcept(std::is_nothrow_default_constructible_v<Compare>) = default;
    explicit RBTree(Compare compare) noexcept : m_compare(std::move(compare)) {}
    RBTree(const RBTree &) = delete;
    RBTree(RBTree && other) noexcept :
        m_root_p(std::exchange(other.m_root_p, nullptr)),
        m_min_p(std::exchange(other.m_min_p, nullptr)),
        m_compare(std::move(other.m_compare)) {}
    RBTree & operator=(const RBTree &) = delete;
    RBTree & operator=(RBTree && other) noexcept
    {
        if (this == std::addressof(other)) { return *this; }
        this->clear();
        m_root_p = std::exchange(other.m_root_p, nullptr);
        m_min_p = std::exchange(other.m_min_p, nullptr);
        m_compare = std::move(other.m_compare);
        return *this;
    }
public:
    bool isEmpty() const noexcept { return m_root_p == nullptr; }
    Node * top() const noexcept { return m_min_p; }
    bool isLinked(const Node & node) const noexcept
    { return link(node).getParent() != nullptr or m_root_p == std::addressof(node); }
    void push(Node & node) noexcept
    {
        assert(not this->isLinked(node));
        Node * const node_p = std::addressof(node);
        link(node_p).reset();
        Node * parent_p = nullptr;
        Node ** slot_pp = &m_root_p;
        bool is_leftmost = true;
        while (*slot_pp) {
            parent_p = *slot_pp;
            const int dir = m_compare(std::as_const(node), std::as_const(*parent_p)) ? 0 : 1;
            if (dir == 1) { is_leftmost = false; }
            slot_pp = &link(parent_p).m_children_p[dir];
        }
        *slot_pp = node_p;
        link(node_p).setParentAndRed(parent_p);
        if (is_leftmost) { m_min_p = node_p; }
        this->insertFixup(node_p);
    }
    Node * pop() noexcept
    {
        Node * const min_p = m_min_p;
        if (min_p) { this->erase(*min_p); }
        return min_p;
    }
    void erase(Node & node) noexcept
    {
        if (not this->isLinked(node)) { return; }
        Node * const z_p = std::addressof(node);
        if (z_p == m_min_p) {
            Node * const right_p = link(z_p).m_children_p[1];
            m_min_p = right_p ? leftmost(right_p) : link(z_p).getParent();
        }
        Node * y_p = z_p;
        bool y_was_black = link(y_p).isBlack();
        Node * x_p = nullptr;
        Node * x_parent_p = nullptr;
        if (not link(z_p).m_children_p[0]) {
            x_p = link(z_p).m_children_p[1];
            x_parent_p = link(z_p).getParent();
            this->transplant(z_p, x_p);
        } else if (not link(z_p).m_children_p[1]) {
            x_p = link(z_p).m_children_p[0];
            x_parent_p = link(z_p).getParent();
            this->transplant(z_p, x_p);
        } else {
            y_p = leftmost(link(z_p).m_children_p[1]);
            y_was_black = link(y_p).isBlack();
            x_p = link(y_p).m_children_p[1];
            if (link(y_p).getParent() == z_p) {
                x_parent_p = y_p;
            } else {
                x_parent_p = link(y_p).getParent();
                this->transplant(y_p, x_p);
                link(y_p).m_children_p[1] = link(z_p).m_children_p[1];
                link(link(y_p).m_children_p[1]).setParent(y_p);
            }
            this->transplant(z_p, y_p);
            link(y_p).m_children_p[0] = link(z_p).m_children_p[0];
            link(link(y_p).m_children_p[0]).setParent(y_p);
            link(y_p).copyColorFrom(link(z_p));
        }
        link(z_p).reset();
        if (y_was_black) { this->eraseFixup(x_p, x_parent_p); }
    }
    void clear() noexcept
    {
        Node * curr_p = std::exchange(m_root_p, nullptr);
        m_min_p = nullptr;
        while (curr_p) {
            if (Node * const left_p = link(curr_p).m_children_p[0]) {
                link(curr_p).m_children_p[0] = link(left_p).m_children_p[1];
                link(left_p).m_children_p[1] = curr_p;
                curr_p = left_p;
            } else {
                Node * const right_p = link(curr_p).m_children_p[1];
                link(curr_p).reset();
                curr_p = right_p;
            }
        }
    }
private:
    static Link & link(Node * node_p) noexcept { return node_p->getOrderedLink(); }
    static const Link & link(const Node & node) noexcept { return node.getOrderedLink(); }
    static bool is_red(const Node * node_p) noexcept { return node_p != nullptr and link(*node_p).isRed(); }
    static bool is_black(const Node * node_p) noexcept { return node_p == nullptr or link(*node_p).isBlack(); }
    static Node * leftmost(Node * node_p) noexcept
    {
        while (link(node_p).m_children_p[0]) { node_p = link(node_p).m_children_p[0]; }
        return node_p;
    }
    void transplant(Node * old_p, Node * rep_p) noexcept
    {
        Node * const parent_p = link(old_p).getParent();
        if (not parent_p) { m_root_p = rep_p; }
        else { link(parent_p).m_children_p[old_p == link(parent_p).m_children_p[1] ? 1 : 0] = rep_p; }
        if (rep_p) { link(rep_p).setParent(parent_p); }
    }
    void rotate(Node * x_p, int dir) noexcept
    {
        const int opp = 1 - dir;
        Node * const y_p = link(x_p).m_children_p[opp];
        Node * const mid_p = link(y_p).m_children_p[dir];
        link(x_p).m_children_p[opp] = mid_p;
        if (mid_p) { link(mid_p).setParent(x_p); }
        Node * const parent_p = link(x_p).getParent();
        link(y_p).setParent(parent_p);
        if (not parent_p) { m_root_p = y_p; }
        else { link(parent_p).m_children_p[x_p == link(parent_p).m_children_p[1] ? 1 : 0] = y_p; }
        link(y_p).m_children_p[dir] = x_p;
        link(x_p).setParent(y_p);
    }
    void insertFixup(Node * z_p) noexcept
    {
        while (Node * parent_p = link(z_p).getParent()) {
            if (link(parent_p).isBlack()) { break; }
            Node * const grand_p = link(parent_p).getParent();
            const int dir = parent_p == link(grand_p).m_children_p[1] ? 1 : 0;
            const int opp = 1 - dir;
            if (Node * const uncle_p = link(grand_p).m_children_p[opp]; is_red(uncle_p)) {
                link(parent_p).setBlack();
                link(uncle_p).setBlack();
                link(grand_p).setRed();
                z_p = grand_p;
            } else {
                if (z_p == link(parent_p).m_children_p[opp]) {
                    z_p = parent_p;
                    this->rotate(z_p, dir);
                    parent_p = link(z_p).getParent();
                }
                link(parent_p).setBlack();
                link(grand_p).setRed();
                this->rotate(grand_p, opp);
                break;
            }
        }
        link(m_root_p).setBlack();
    }
    void eraseFixup(Node * x_p, Node * x_parent_p) noexcept
    {
        while (x_p != m_root_p and is_black(x_p)) {
            const int dir = x_p == link(x_parent_p).m_children_p[1] ? 1 : 0;
            const int opp = 1 - dir;
            Node * w_p = link(x_parent_p).m_children_p[opp];
            if (is_red(w_p)) {
                link(w_p).setBlack();
                link(x_parent_p).setRed();
                this->rotate(x_parent_p, dir);
                w_p = link(x_parent_p).m_children_p[opp];
            }
            if (is_black(link(w_p).m_children_p[0]) and is_black(link(w_p).m_children_p[1])) {
                link(w_p).setRed();
                x_p = x_parent_p;
                x_parent_p = link(x_p).getParent();
            } else {
                if (is_black(link(w_p).m_children_p[opp])) {
                    if (link(w_p).m_children_p[dir]) { link(link(w_p).m_children_p[dir]).setBlack(); }
                    link(w_p).setRed();
                    this->rotate(w_p, opp);
                    w_p = link(x_parent_p).m_children_p[opp];
                }
                link(w_p).copyColorFrom(link(x_parent_p));
                link(x_parent_p).setBlack();
                if (link(w_p).m_children_p[opp]) { link(link(w_p).m_children_p[opp]).setBlack(); }
                this->rotate(x_parent_p, dir);
                x_p = m_root_p;
                break;
            }
        }
        if (x_p) { link(x_p).setBlack(); }
    }
private:
    Node * m_root_p = nullptr;
    Node * m_min_p = nullptr;
    LCF_ASYNC_NO_UNIQUE_ADDRESS Compare m_compare {};
};

template <typename Node>
struct OrderedLinkFor<RBTree, Node> { using type = RBTreeLink<Node>; };

} // namespace lcf::async::queue::intrusive
