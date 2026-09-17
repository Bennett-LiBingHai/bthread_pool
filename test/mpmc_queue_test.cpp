#include "bthread_pool/mpmc_queue.h"
#include <gtest/gtest.h>
#include <thread>
#include <vector>

using namespace BThreadPool;

// ============================================================
// 单线程 入队/出队
// ============================================================

TEST(MPMCQueueTest, EnqueueDequeueOne)
{
    MPMCQueue q(8);
    int value = 0;
    EXPECT_TRUE(q.enqueue(Task(1, [&value] { value = 42; })));
    auto task = q.dequeue();
    ASSERT_TRUE(task.has_value());
    task.value()();
    EXPECT_EQ(value, 42);
}

TEST(MPMCQueueTest, FifoOrder)
{
    MPMCQueue q(8);
    std::vector<int> results;

    q.enqueue(Task(1, [&results] { results.push_back(1); }));
    q.enqueue(Task(2, [&results] { results.push_back(2); }));
    q.enqueue(Task(3, [&results] { results.push_back(3); }));

    for (int i = 0; i < 3; ++i)
    {
        auto t = q.dequeue();
        ASSERT_TRUE(t.has_value());
        t.value()();
    }

    ASSERT_EQ(results.size(), 3u);
    EXPECT_EQ(results[0], 1);
    EXPECT_EQ(results[1], 2);
    EXPECT_EQ(results[2], 3);
}

// ============================================================
// 空队列出队
// ============================================================

TEST(MPMCQueueTest, DequeueEmpty)
{
    MPMCQueue q(8);
    auto task = q.dequeue();
    EXPECT_FALSE(task.has_value());
}

TEST(MPMCQueueTest, Empty)
{
    MPMCQueue q(8);
    EXPECT_TRUE(q.empty());
    EXPECT_EQ(q.size(), 0u);
}

// ============================================================
// 满队列入队
// ============================================================

TEST(MPMCQueueTest, EnqueueFull)
{
    MPMCQueue q(2);
    EXPECT_TRUE(q.enqueue(Task(1, [] {})));
    EXPECT_TRUE(q.enqueue(Task(2, [] {})));
    // 第三个应失败（队列满）
    bool ok = q.enqueue(Task(3, [] {}));
    EXPECT_FALSE(ok);
}

// ============================================================
// 批量出队
// ============================================================

TEST(MPMCQueueTest, DequeueBatchPartial)
{
    MPMCQueue q(8);
    for (int i = 0; i < 5; ++i)
    {
        q.enqueue(Task(i, [] {}));
    }
    auto batch = q.dequeue_batch(3);
    EXPECT_EQ(batch.size(), 3u);
    EXPECT_EQ(q.size(), 2u);
}

TEST(MPMCQueueTest, DequeueBatchAll)
{
    MPMCQueue q(8);
    for (int i = 0; i < 3; ++i)
    {
        q.enqueue(Task(i, [] {}));
    }
    auto batch = q.dequeue_batch(10);  // 请求多于存量
    EXPECT_EQ(batch.size(), 3u);
    EXPECT_TRUE(q.empty());
}

// ============================================================
// M4: 无锁高并发压力测试（4 生产者 + 4 消费者 × 100k 任务）
// ============================================================

TEST(MPMCQueueTest, StressMultiProducerMultiConsumer)
{
    constexpr int N = 100'000;
    MPMCQueue q(4096);
    std::atomic<int> produced{0};
    std::atomic<int> consumed{0};
    std::atomic<bool> done{false};

    // 4 个生产者
    std::vector<std::thread> producers;
    producers.reserve(4);
    for (int p = 0; p < 4; ++p)
    {
        producers.emplace_back([&, start = p] {
            for (int i = start; i < N; i += 4)
            {
                while (!q.enqueue(
                    Task(i, [&consumed] { consumed.fetch_add(1, std::memory_order_relaxed); })))
                {
                    // 队列满，自旋重试
                    std::this_thread::yield();
                }
                produced.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    // 4 个消费者
    std::vector<std::thread> consumers;
    consumers.reserve(4);
    for (int c = 0; c < 4; ++c)
    {
        consumers.emplace_back([&] {
            for (;;)
            {
                auto task = q.dequeue();
                if (task.has_value())
                {
                    task.value()();
                }
                else if (produced.load() == N && q.empty())
                {
                    break;
                }
                else
                {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (auto& t : producers)
        t.join();
    for (auto& t : consumers)
        t.join();

    EXPECT_EQ(produced.load(), N);
    EXPECT_EQ(consumed.load(), N);
    EXPECT_TRUE(q.empty());
}

// ============================================================
// M4: 环形缓冲区绕回测试（验证 sequence ABA 保护）
// ============================================================

TEST(MPMCQueueTest, WrapAround)
{
    constexpr int CAP = 4;       // 小容量促进快速绕回
    constexpr int ROUNDS = 100;  // 绕回次数
    MPMCQueue q(CAP);
    int total = 0;

    for (int r = 0; r < ROUNDS; ++r)
    {
        // 填满
        for (int i = 0; i < CAP; ++i)
        {
            EXPECT_TRUE(q.enqueue(Task(i, [&total] { total++; })));
        }
        // 此时队列已满
        EXPECT_FALSE(q.enqueue(Task(0, [] {})));

        // 全部取出
        for (int i = 0; i < CAP; ++i)
        {
            auto t = q.dequeue();
            ASSERT_TRUE(t.has_value());
            t.value()();
        }
        EXPECT_TRUE(q.empty());
    }

    EXPECT_EQ(total, CAP * ROUNDS);
}

// ============================================================
// M4: 容量向上取整验证
// ============================================================

TEST(MPMCQueueTest, CapacityRounding)
{
    MPMCQueue q(3);  // 向上取整到 4
    for (int i = 0; i < 4; ++i)
    {
        EXPECT_TRUE(q.enqueue(Task(i, [] {})));
    }
    EXPECT_FALSE(q.enqueue(Task(4, [] {})));  // 第 5 个失败
}

TEST(MPMCQueueTest, CapacityAlreadyPowerOfTwo)
{
    MPMCQueue q(8);
    for (int i = 0; i < 8; ++i)
    {
        EXPECT_TRUE(q.enqueue(Task(i, [] {})));
    }
    EXPECT_FALSE(q.enqueue(Task(8, [] {})));
}

// ============================================================
// M4: 多生产者满队列竞争
// ============================================================

TEST(MPMCQueueTest, ConcurrentFullQueue)
{
    constexpr int CAP = 8;
    constexpr int N = 1000;
    MPMCQueue q(CAP);
    std::atomic<int> enqueued{0};
    std::atomic<int> rejected{0};

    // 大量生产者尝试入队，容量有限
    std::vector<std::thread> threads;
    threads.reserve(8);
    for (int t = 0; t < 8; ++t)
    {
        threads.emplace_back([&] {
            for (int i = 0; i < N; ++i)
            {
                bool ok = q.enqueue(Task(i, [] {}));
                if (ok)
                    enqueued.fetch_add(1, std::memory_order_relaxed);
                else
                    rejected.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    for (auto& t : threads)
        t.join();

    // 所有成功入队的任务应能取出
    int dequeued = 0;
    while (auto t = q.dequeue())
    {
        t.value()();
        ++dequeued;
    }

    EXPECT_EQ(dequeued, enqueued.load());
    EXPECT_EQ(enqueued.load() + rejected.load(), N * 8);
}

TEST(MPMCQueueTest, DequeueBatchEmpty)
{
    MPMCQueue q(8);
    auto batch = q.dequeue_batch(5);
    EXPECT_EQ(batch.size(), 0u);
}

// ============================================================
// 多线程 生产者-消费者
// ============================================================

TEST(MPMCQueueTest, ConcurrentProducerConsumer)
{
    constexpr int N = 1000;
    MPMCQueue q(4096);
    std::atomic<int> total{0};

    // 2 个生产者
    std::thread p1([&] {
        for (int i = 0; i < N / 2; ++i)
            q.enqueue(Task(i, [&total] { total.fetch_add(1); }));
    });
    std::thread p2([&] {
        for (int i = 0; i < N / 2; ++i)
            q.enqueue(Task(i, [&total] { total.fetch_add(1); }));
    });

    p1.join();
    p2.join();

    // 单消费者批量取
    int executed = 0;
    while (executed < N)
    {
        auto t = q.dequeue();
        if (t.has_value())
        {
            t.value()();
            ++executed;
        }
    }

    EXPECT_EQ(total.load(), N);
    EXPECT_TRUE(q.empty());
}

// ============================================================
// 多线程 多消费者
// ============================================================

TEST(MPMCQueueTest, ConcurrentMultiConsumer)
{
    constexpr int N = 500;
    MPMCQueue q(4096);
    std::atomic<int> counter{0};

    for (int i = 0; i < N; ++i)
    {
        q.enqueue(Task(i, [&counter] { counter.fetch_add(1); }));
    }

    std::vector<std::thread> consumers;
    consumers.reserve(4);
    for (int t = 0; t < 4; ++t)
    {
        consumers.emplace_back([&] {
            for (;;)
            {
                auto task = q.dequeue();
                if (task.has_value())
                {
                    task.value()();
                }
                else if (counter.load() == N)
                {
                    break;
                }
            }
        });
    }

    for (auto& t : consumers)
        t.join();
    EXPECT_EQ(counter.load(), N);
    EXPECT_TRUE(q.empty());
}

// ============================================================
// 边界
// ============================================================

TEST(MPMCQueueTest, CapacityOne)
{
    MPMCQueue q(1);
    EXPECT_TRUE(q.enqueue(Task(1, [] {})));
    EXPECT_TRUE(q.empty() == false);
    auto t = q.dequeue();
    EXPECT_TRUE(t.has_value());
    EXPECT_TRUE(q.empty());
}
