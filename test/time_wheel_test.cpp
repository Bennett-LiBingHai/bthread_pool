#include "bthread_pool/time_wheel.h"
#include <atomic>
#include <chrono>
#include <gtest/gtest.h>
#include <thread>
#include <vector>

using namespace BThreadPool;

// ============================================================
// 基础构造/启停
// ============================================================

TEST(TimeWheelTest, ConstructAndDestroy)
{
    int count = 0;
    TimeWheel tw(10, 100, [&count](Task) { count++; });
    // 不启动：析构不卡死
}

TEST(TimeWheelTest, StartAndStop)
{
    int count = 0;
    TimeWheel tw(10, 100, [&count](Task) { count++; });
    tw.start();
    tw.stop();
    // 无死锁、正常退出
    SUCCEED();
}

// ============================================================
// 单任务延迟
// ============================================================

TEST(TimeWheelTest, SingleTaskExecuted)
{
    std::atomic<int> value{0};
    {
        TimeWheel tw(10, 20, [&value](Task t) {
            t();
            value.store(2, std::memory_order_release);
        });
        tw.start();

        Task task(1, [&value] { value.store(1); });
        // 延迟 50ms（3 ticks），应远小于 500ms
        tw.add_task(std::chrono::milliseconds(50), std::move(task));
    }  // 析构 stop + join，确保任务已处理

    EXPECT_GE(value.load(), 1);
}

// ============================================================
// 多任务同槽
// ============================================================

TEST(TimeWheelTest, MultipleTasksSameSlot)
{
    std::atomic<int> counter{0};
    {
        TimeWheel tw(10, 50, [&counter](Task t) { t(); });
        tw.start();

        for (int i = 0; i < 5; ++i)
        {
            Task task(i, [&counter] { counter.fetch_add(1); });
            tw.add_task(std::chrono::milliseconds(50), std::move(task));
        }
    }

    EXPECT_EQ(counter.load(), 5);
}

// ============================================================
// 跨槽延迟
// ============================================================

TEST(TimeWheelTest, TasksAcrossMultipleSlots)
{
    std::atomic<int> counter{0};
    {
        TimeWheel tw(10, 20, [&counter](Task t) { t(); });
        tw.start();

        // 分别在 40ms、80ms、120ms 后，落在不同槽
        for (int i = 0; i < 3; ++i)
        {
            Task task(i, [&counter] { counter.fetch_add(1); });
            tw.add_task(std::chrono::milliseconds(40 + i * 40), std::move(task));
        }
    }

    EXPECT_EQ(counter.load(), 3);
}

// ============================================================
// 空 TimeWheel 正常启停
// ============================================================

TEST(TimeWheelTest, EmptyTimeWheelStopsCleanly)
{
    TimeWheel tw(10, 10, [](Task) {});
    tw.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    tw.stop();
    SUCCEED();
}

// ============================================================
// 停止后不再处理新任务
// ============================================================

TEST(TimeWheelTest, StopStopsProcessing)
{
    std::atomic<int> counter{0};
    TimeWheel tw(10, 100, [&counter](Task t) { t(); });
    tw.start();

    Task task(1, [&counter] { counter.fetch_add(1); });
    tw.add_task(std::chrono::milliseconds(200), std::move(task));

    // 只等一小段时间后立即停止，任务不应被执行
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    tw.stop_now();

    EXPECT_EQ(counter.load(), 0);
}

// ============================================================
// 多次启停
// ============================================================

TEST(TimeWheelTest, RestartAfterStop)
{
    std::atomic<int> counter{0};
    TimeWheel tw(10, 20, [&counter](Task t) { t(); });

    tw.start();
    tw.stop();

    // 第二次
    tw.start();
    Task task(1, [&counter] { counter.fetch_add(1); });
    tw.add_task(std::chrono::milliseconds(50), std::move(task));
    tw.stop();

    EXPECT_EQ(counter.load(), 1);
}
