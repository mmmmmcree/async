#pragma once

#include <async/config/macros.h>

#include <concepts>
#include <ranges>
#include <system_error>
#include <type_traits>

LCF_ASYNC_EXPORT
namespace lcf::async {

template <typename Node>
concept linked_node_c = requires(Node & node, const Node & const_node, Node * next_p) {
    { const_node.getNext() } noexcept -> std::same_as<Node *>;
    { node.setNext(next_p) } noexcept -> std::same_as<void>;
};

template <typename Node, typename Link>
concept ordered_link_node_c = requires(Node & node, const Node & const_node) {
    { node.getOrderedLink() } noexcept -> std::same_as<Link &>;
    { const_node.getOrderedLink() } noexcept -> std::same_as<const Link &>;
};

template <typename Compare, typename Node>
concept ordered_compare_c = std::is_nothrow_move_constructible_v<Compare>
    and requires(const Compare & compare, const Node & left, const Node & right) {
        { compare(left, right) } noexcept -> std::same_as<bool>;
    };

template <typename Queue, typename Node>
concept intrusive_ordered_queue_c = std::default_initializable<Queue>
    and requires(Queue & queue, const Queue & const_queue, Node & node, const Node & const_node) {
        typename Queue::value_t;
        requires std::same_as<typename Queue::value_t, Node>;
        { const_queue.isEmpty() } noexcept -> std::same_as<bool>;
        { const_queue.top() } noexcept -> std::same_as<Node *>;
        { queue.push(node) } noexcept -> std::same_as<void>;
        { queue.pop() } noexcept -> std::same_as<Node *>;
        { queue.erase(node) } noexcept -> std::same_as<void>;
        { const_queue.isLinked(const_node) } noexcept -> std::same_as<bool>;
        { queue.clear() } noexcept -> std::same_as<void>;
    };

namespace queue::intrusive {

template <template <typename, typename> typename Container, typename Node>
struct OrderedLinkFor;

template <template <typename, typename> typename Container, typename Node>
using ordered_link_t = typename OrderedLinkFor<Container, Node>::type;

} // namespace queue::intrusive

template <typename Queue>
concept consumer_deque_c = requires(Queue & queue, const Queue & const_queue) {
    typename Queue::value_t;
    { queue.popFront() } noexcept -> std::same_as<typename Queue::value_t *>;
    { queue.popBack() } noexcept -> std::same_as<typename Queue::value_t *>;
    { const_queue.isEmpty() } noexcept -> std::same_as<bool>;
};

template <typename Queue>
concept consumer_queue_c = consumer_deque_c<Queue> or requires(Queue & queue, const Queue & const_queue) {
    typename Queue::value_t;
    { queue.pop() } noexcept -> std::same_as<typename Queue::value_t *>;
    { const_queue.isEmpty() } noexcept -> std::same_as<bool>;
};

template <typename Queue>
concept producer_queue_c = requires { typename Queue::value_t; }
    and requires(Queue & queue, typename Queue::value_t & value) {
        { queue.enqueue(value) } noexcept -> std::same_as<std::error_code>;
    };

template <typename Queue>
concept queue_c = consumer_queue_c<Queue> and producer_queue_c<Queue>;

template <typename Queues>
concept consumer_queue_range_c = std::ranges::input_range<Queues>
    and (std::is_lvalue_reference_v<std::ranges::range_reference_t<Queues>>
        or std::is_pointer_v<std::remove_reference_t<std::ranges::range_reference_t<Queues>>>)
    and consumer_queue_c<std::remove_pointer_t<std::remove_reference_t<std::ranges::range_reference_t<Queues>>>>;

template <typename Queues>
concept producer_queue_range_c = std::ranges::input_range<Queues>
    and (std::is_lvalue_reference_v<std::ranges::range_reference_t<Queues>>
        or std::is_pointer_v<std::remove_reference_t<std::ranges::range_reference_t<Queues>>>)
    and producer_queue_c<std::remove_pointer_t<std::remove_reference_t<std::ranges::range_reference_t<Queues>>>>;

template <typename Queue>
concept value_queue_c = queue_c<Queue> and requires {
        typename Queue::value_t;
        requires std::same_as<decltype(Queue::k_supports_multiple_producers), const bool>;
        requires std::same_as<decltype(Queue::k_supports_multiple_consumers), const bool>;
        typename std::bool_constant<Queue::k_supports_multiple_producers>;
        typename std::bool_constant<Queue::k_supports_multiple_consumers>;
    } and requires(Queue & queue) {
        { queue.close() } noexcept -> std::same_as<void>;
    };

} // namespace lcf::async
