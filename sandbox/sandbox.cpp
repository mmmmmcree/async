#include <async/async.h>

#include <tuple>
#include <utility>

int main()
{
    namespace async = lcf::async;
    namespace ex = async::exec;
    auto work = ex::just(21) | ex::then([](int value) noexcept { return value * 2; });
    auto result = async::this_thread::sync_wait(std::move(work));
    return result.has_value() && std::get<0>(*result) == 42 ? 0 : 1;
}
