#if LCF_TEST_USE_MODULES
#include <gtest/gtest.h>
#include <array>
#include <cstddef>
#include <memory_resource>
#include <optional>
#include <tuple>
#include <utility>
#include "library_under_test.h"
#else
#include "library_under_test.h"
#include <gtest/gtest.h>
#include <array>
#include <cstddef>
#include <memory_resource>
#include <optional>
#include <tuple>
#include <utility>
#endif

namespace async = lcf::async;
namespace ex = async::exec;

namespace {

struct SimpleReceiver
{
    using receiver_concept = async::protocols::receiver_t;
    int * computed_p;
    bool * completed_p;
    void set_value(int value) && noexcept
    {
        *computed_p = value;
        *completed_p = true;
    }
    template <typename Error> void set_error(Error &&) && noexcept { *completed_p = true; }
    void set_stopped() && noexcept { *completed_p = true; }
};

} // namespace

TEST(AsyncPublicApi, SyncWaitPipeline)
{
    auto work = ex::just(21) | ex::then([](int value) noexcept { return value * 2; });
    auto result = async::this_thread::sync_wait(std::move(work));
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(std::get<0>(*result), 42);
}

TEST(AsyncPublicApi, RuntimeContextScheduleAndDrive)
{
    std::array<std::byte, 16 * 1024> storage {};
    std::pmr::monotonic_buffer_resource memory {
        storage.data(), storage.size(), std::pmr::null_memory_resource()};

    async::RuntimeContextInfo info;
    info.setMemoryResources(memory, memory).setWorkerCount(0);
    const auto shared_token = info.addSharedScheduler();

    std::optional<async::RuntimeContext> slot;
    ASSERT_FALSE(async::RuntimeContext::emplace(slot, std::move(info)));
    auto & runtime_context = *slot;
    ASSERT_FALSE(runtime_context.start());

    const auto submission_port = runtime_context.getSubmissionPort();
    const auto sched = submission_port.getSchedulerHandle(shared_token);

    int computed = 0;
    bool completed = false;
    auto sender = ex::schedule(sched) | ex::then([]() noexcept { return 42; });
    auto op = ex::connect(std::move(sender), SimpleReceiver {&computed, &completed});
    ex::start(op);

    while (not completed) {
        ASSERT_FALSE(runtime_context.driveOne().getErrorCode());
    }

    EXPECT_EQ(computed, 42);
    EXPECT_FALSE(runtime_context.drain());
}
