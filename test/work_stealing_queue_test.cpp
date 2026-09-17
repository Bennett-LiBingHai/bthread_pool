#include "bthread_pool/work_stealing_queue.h"
#include <atomic>
#include <chrono>
#include <gtest/gtest.h>
#include <thread>

using namespace BThreadPool;

// ============================================================
// 单线程 push / pop（owner 端 LIFO）
// ============================================================

TEST(WorkStealingQueueTest, PushPopOne)
{
    WorkStealingQueue q(8);
    int value = 0;
    EXPECT_TRUE(q.push(Task(1, [&value] { value = 99; })));
    auto task = q.pop();
    ASSERT_TRUE(task.has_value());
    task.value()();
    EXPECT_EQ(value, 99);
}

TEST(WorkStealingQueueTest, PushPopMulti)
{
    WorkStealingQueue q(8);
    std::vector<int> results;

    q.push(Task(1, [&results] { results.push_back(1); }));
    q.push(Task(2, [&results] { results.push_back(2); }));
    q.push(Task(3, [&results] { results.push_back(3); }));

    // 后进先出（push 尾插、pop 尾出 → LIFO）
    for (int i = 0; i < 3; ++i)
    {
        auto t = q.pop();
        ASSERT_TRUE(t.has_value());
        t.value()();
    }

    ASSERT_EQ(results.size(), 3u);
    EXPECT_EQ(results[0], 3);
    EXPECT_EQ(results[1], 2);
    EXPECT_EQ(results[2], 1);
}

// ============================================================
// 空队列
// ============================================================

TEST(WorkStealingQueueTest, PopEmpty)
{
    WorkStealingQueue q(8);
    EXPECT_FALSE(q.pop().has_value());
}

TEST(WorkStealingQueueTest, StealEmpty)
{
    WorkStealingQueue q(8);
    EXPECT_FALSE(q.steal().has_value());
}

TEST(WorkStealingQueueTest, EmptyAndSize)
{
    WorkStealingQueue q(8);
    EXPECT_TRUE(q.empty());
    EXPECT_EQ(q.size(), 0u);

    q.push(Task(1, [] {}));
    EXPECT_FALSE(q.empty());
    EXPECT_EQ(q.size(), 1u);
}

// ============================================================
// push + steal（窃取场景：owner LIFO，thief FIFO）
// ============================================================

TEST(WorkStealingQueueTest, StealScenario)
{
    WorkStealingQueue q(8);
    int results[3] = {};

    // owner 尾插：buffer = [1, 2, 3]，head→1, tail→3
    q.push(Task(1, [&results] { results[0] = 1; }));
    q.push(Task(2, [&results] { results[1] = 2; }));
    q.push(Task(3, [&results] { results[2] = 3; }));

    // owner 尾出一个（LIFO，取最新的 3）
    auto local = q.pop();
    ASSERT_TRUE(local.has_value());
    local.value()();
    EXPECT_EQ(results[2], 3);

    // thief 头出（FIFO，取最旧的 1）
    auto stolen = q.steal();
    ASSERT_TRUE(stolen.has_value());
    stolen.value()();
    EXPECT_EQ(results[0], 1);

    // owner 再取最后一个
    auto last = q.pop();
    ASSERT_TRUE(last.has_value());
    last.value()();
    EXPECT_EQ(results[1], 2);
}

// ============================================================
// 多线程窃取
// ============================================================

TEST(WorkStealingQueueTest, ConcurrentSteal)
{
    constexpr int N = 200;
    WorkStealingQueue q(1024);
    std::atomic<int> counter{0};

    // owner 先填满任务
    for (int i = 0; i < N; ++i)
    {
        q.push(Task(i, [&counter] { counter.fetch_add(1); }));
    }

    // 启动窃取线程
    std::thread thief([&] {
        for (int i = 0; i < N / 2; ++i)
        {
            auto t = q.steal();
            if (t.has_value())
                t.value()();
        }
    });

    // owner 从 tail 端取
    for (int i = 0; i < N / 2; ++i)
    {
        auto t = q.pop();
        if (t.has_value())
            t.value()();
    }

    thief.join();

    // 消费剩余
    while (true)
    {
        auto t = q.pop();
        if (!t.has_value())
            break;
        t.value()();
    }

    EXPECT_EQ(counter.load(), N);
    EXPECT_TRUE(q.empty());
}

// ============================================================
// 满
// ============================================================

TEST(WorkStealingQueueTest, PushFull)
{
    WorkStealingQueue q(2);  // capacity_ = 2，有效容量 = 1（预留 1 槽位防绕回竞争）
    EXPECT_TRUE(q.push(Task(1, [] {})));
    // 第二个应拒绝（1 >= capacity_-1 = 1）
    EXPECT_FALSE(q.push(Task(2, [] {})));
}

// ============================================================
// M4: 多 thief 并发窃取（Chase-Lev 无锁正确性核心验证）
// ============================================================

TEST(WorkStealingQueueTest, MultipleThieves)
{
    constexpr int N = 500;
    WorkStealingQueue q(1024);
    std::atomic<int> counter{0};

    for (int i = 0; i < N; ++i)
    {
        q.push(Task(i, [&counter] { counter.fetch_add(1); }));
    }

    std::atomic<int> stolen{0};
    constexpr int NUM_THIEVES = 6;

    std::vector<std::thread> thieves;
    thieves.reserve(NUM_THIEVES);
    for (int t = 0; t < NUM_THIEVES; ++t)
    {
        thieves.emplace_back([&] {
            for (;;)
            {
                auto task = q.steal();
                if (task.has_value())
                {
                    task.value()();
                    stolen.fetch_add(1, std::memory_order_relaxed);
                }
                else if (q.empty())
                {
                    break;
                }
            }
        });
    }

    // owner 从 tail 取
    int owner_taken = 0;
    while (!q.empty())
    {
        auto task = q.pop();
        if (task.has_value())
        {
            task.value()();
            ++owner_taken;
        }
    }

    for (auto& t : thieves)
        t.join();

    EXPECT_EQ(counter.load(), N);
    EXPECT_EQ(stolen.load() + owner_taken, N);
}

// ============================================================
// M4: 末尾元素竞争 — owner pop 与 thief steal 抢最后一个任务
// ============================================================

TEST(WorkStealingQueueTest, LastElementRace)
{
    constexpr int ITERATIONS = 10000;
    std::atomic<int> total{0};

    for (int iter = 0; iter < ITERATIONS; ++iter)
    {
        WorkStealingQueue q(2);  // capacity=2 (pow2)

        // push 1 个任务（只有 1 个元素，强制 pop/steal 竞争末尾）
        bool pushed = q.push(Task(1, [&total] { total.fetch_add(1, std::memory_order_relaxed); }));
        ASSERT_TRUE(pushed);

        std::atomic<bool> steal_done{false};
        std::optional<Task> stolen;
        std::optional<Task> popped;

        std::thread thief([&] {
            stolen = q.steal();
            if (stolen.has_value())
                stolen.value()();
            steal_done.store(true, std::memory_order_release);
        });

        // owner 尝试 pop（在 thief 启动后尽快执行）
        popped = q.pop();
        if (popped.has_value())
            popped.value()();

        thief.join();

        // 关键：只有一个能成功
        int success = (stolen.has_value() ? 1 : 0) + (popped.has_value() ? 1 : 0);
        EXPECT_EQ(success, 1) << "iteration " << iter
                              << ": both or neither claimed the last element";
    }

    EXPECT_EQ(total.load(), ITERATIONS);
}

// ============================================================
// M4: 高并发 push/pop/steal 混合压力测试
// ============================================================

TEST(WorkStealingQueueTest, StressMixedConcurrency)
{
    constexpr int N = 5000;
    WorkStealingQueue q(1024);
    std::atomic<int> counter{0};
    std::atomic<bool> stop{false};

    // owner 线程：push + pop 交替
    std::thread owner([&] {
        int pushed = 0;
        while (pushed < N)
        {
            if (q.push(
                    Task(pushed, [&counter] { counter.fetch_add(1, std::memory_order_relaxed); })))
            {
                ++pushed;
            }
        }
        // 等 thief 结束
        while (!stop.load(std::memory_order_acquire))
        {
            auto t = q.pop();
            if (t.has_value())
                t.value()();
            else
                std::this_thread::yield();
        }
        // 清空剩余
        while (true)
        {
            auto t = q.pop();
            if (t.has_value())
                t.value()();
            else
                break;
        }
    });

    // thief 线程：持续 steal
    std::thread thief([&] {
        while (!stop.load(std::memory_order_acquire))
        {
            auto t = q.steal();
            if (t.has_value())
            {
                t.value()();
            }
            else if (counter.load() >= N && q.empty())
            {
                break;
            }
        }
    });

    // 等待 counter 达到 N（所有 push 的任务都被执行）
    while (counter.load(std::memory_order_relaxed) < N)
    {
        std::this_thread::yield();
    }
    stop.store(true, std::memory_order_release);

    owner.join();
    thief.join();

    EXPECT_EQ(counter.load(), N);
    EXPECT_TRUE(q.empty());
}

// ============================================================
// M4: 快速 push/pop 交替（验证 push 中的 acquire 正确看到 head 前进）
// ============================================================

TEST(WorkStealingQueueTest, RapidPushPop)
{
    constexpr int N = 10000;
    WorkStealingQueue q(1024);
    int total = 0;

    for (int i = 0; i < N; ++i)
    {
        q.push(Task(i, [&total] { total++; }));
        auto t = q.pop();
        ASSERT_TRUE(t.has_value());
        t.value()();
    }

    EXPECT_EQ(total, N);
    EXPECT_TRUE(q.empty());
}

// ============================================================
// M4: 容量向上取整验证
// ============================================================

TEST(WorkStealingQueueTest, CapacityRounding)
{
    WorkStealingQueue q(3);  // 向上取整 capacity_=4，有效容量=3
    for (int i = 0; i < 3; ++i)
    {
        EXPECT_TRUE(q.push(Task(i, [] {})));
    }
    EXPECT_FALSE(q.push(Task(4, [] {})));  // 第 4 个失败
}

TEST(WorkStealingQueueTest, CapacityOneRoundUp)
{
    WorkStealingQueue q(1);                // capacity_ 最小 2，有效容量 = 1
    EXPECT_TRUE(q.push(Task(1, [] {})));   // 1 个成功
    EXPECT_FALSE(q.push(Task(2, [] {})));  // 第 2 个失败
}

// ============================================================
// M4: 窃取失败不丢数据（thief CAS 失败应为其他 thief 已取走）
// ============================================================

TEST(WorkStealingQueueTest, NoLostTasksWithManyThieves)
{
    constexpr int N = 200;
    WorkStealingQueue q(256);
    std::atomic<int> counter{0};

    for (int i = 0; i < N; ++i)
    {
        ASSERT_TRUE(
            q.push(Task(i, [&counter] { counter.fetch_add(1, std::memory_order_relaxed); })));
    }

    std::vector<std::thread> thieves;
    thieves.reserve(4);
    std::atomic<int> steal_attempts{0};
    std::atomic<int> steal_success{0};
    std::atomic<int> steal_fail{0};

    for (int t = 0; t < 4; ++t)
    {
        thieves.emplace_back([&] {
            for (;;)
            {
                auto task = q.steal();
                steal_attempts.fetch_add(1, std::memory_order_relaxed);
                if (task.has_value())
                {
                    task.value()();
                    steal_success.fetch_add(1, std::memory_order_relaxed);
                }
                else if (q.empty())
                {
                    steal_fail.fetch_add(1, std::memory_order_relaxed);
                    break;
                }
                else
                {
                    steal_fail.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }

    for (auto& t : thieves)
        t.join();

    // 所有 N 个任务都被执行
    EXPECT_EQ(counter.load(), N);
    EXPECT_EQ(steal_success.load(), N);  // thief 取走了全部
}
