#include "bthread_pool/event_count.h"
#include <atomic>
#include <chrono>
#include <gtest/gtest.h>
#include <thread>
#include <vector>

using namespace BThreadPool;

// ============================================================
// prepare_wait 基础
// ============================================================

TEST(EventCountTest, PrepareWaitReturnsCurrentCount)
{
    EventCount ec;
    uint32_t gen = ec.prepare_wait();
    EXPECT_EQ(gen, 0u);
}

TEST(EventCountTest, NotifyOneIncrementsCount)
{
    EventCount ec;
    uint32_t gen = ec.prepare_wait();
    ec.notify_one();
    uint32_t new_gen = ec.prepare_wait();
    EXPECT_GT(new_gen, gen);
}

// ============================================================
// wait / notify_one 往返
// ============================================================

TEST(EventCountTest, WaitWakesOnNotifyOne)
{
    EventCount ec;
    std::atomic<bool> woken{false};

    std::thread waiter([&] {
        uint32_t gen = ec.prepare_wait();  // gen = 0
        ec.wait(gen);                      // 阻塞直到 count_ != 0
        woken.store(true, std::memory_order_release);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    ec.notify_one();  // count_ 0→1, 唤醒 waiter

    waiter.join();
    EXPECT_TRUE(woken.load());
}

// 先 notify 再 prepare_wait → gen 已更新 → 用旧 gen 去 wait 才立即返回
TEST(EventCountTest, WaitWithStaleGenReturnsImmediately)
{
    EventCount ec;

    uint32_t old_gen = ec.prepare_wait();  // old_gen = 0
    ec.notify_one();                       // count_ 0→1
    // 用旧 gen 去 wait → count_(1) != old_gen(0) → 立即返回

    auto start = std::chrono::steady_clock::now();
    ec.wait(old_gen);
    auto elapsed = std::chrono::steady_clock::now() - start;

    EXPECT_LT(elapsed, std::chrono::milliseconds(1));
}

// ============================================================
// 握手往返：producer 等 consumer 确认后再发下一个通知
// ============================================================

TEST(EventCountTest, HandshakeRoundTrip)
{
    EventCount ec;
    std::atomic<bool> consumer_done{false};
    std::atomic<int> rounds{0};
    constexpr int N = 100;

    std::thread consumer([&] {
        for (int i = 0; i < N; ++i)
        {
            uint32_t gen = ec.prepare_wait();
            consumer_done.store(true, std::memory_order_release);
            ec.wait(gen);  // 阻塞直到 producer 通知
            rounds.fetch_add(1, std::memory_order_relaxed);
        }
    });

    for (int i = 0; i < N; ++i)
    {
        // 等 consumer 进入 wait 状态
        while (!consumer_done.load(std::memory_order_acquire))
        {
            std::this_thread::yield();
        }
        consumer_done.store(false, std::memory_order_release);
        ec.notify_one();  // 通知 consumer 本轮
    }

    consumer.join();
    EXPECT_EQ(rounds.load(), N);
}

// ============================================================
// wait_for 超时
// ============================================================

TEST(EventCountTest, WaitForReturnsFalseOnTimeout)
{
    EventCount ec;
    uint32_t gen = ec.prepare_wait();
    auto start = std::chrono::steady_clock::now();
    bool ok = ec.wait_for(gen, std::chrono::milliseconds(10));
    auto elapsed = std::chrono::steady_clock::now() - start;

    EXPECT_FALSE(ok);
    EXPECT_GE(elapsed, std::chrono::milliseconds(9));
}

TEST(EventCountTest, WaitForReturnsTrueOnNotify)
{
    EventCount ec;
    std::atomic<bool> result{false};

    std::thread waiter([&] {
        uint32_t gen = ec.prepare_wait();
        result.store(ec.wait_for(gen, std::chrono::seconds(1)), std::memory_order_release);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    ec.notify_one();

    waiter.join();
    EXPECT_TRUE(result.load());
}

TEST(EventCountTest, WaitForZeroTimeout)
{
    EventCount ec;
    uint32_t gen = ec.prepare_wait();
    // 零超时，无人通知 → 立即返回 false
    bool ok = ec.wait_for(gen, std::chrono::microseconds(0));
    EXPECT_FALSE(ok);

    // 用旧 gen 去 wait_for（count 已变） → 立即返回 true
    uint32_t old_gen = gen;
    ec.notify_one();
    ok = ec.wait_for(old_gen, std::chrono::microseconds(0));
    EXPECT_TRUE(ok);
}

// ============================================================
// notify_all 唤醒所有等待者
// ============================================================

TEST(EventCountTest, NotifyAllWakesAllWaiters)
{
    EventCount ec;
    std::atomic<int> woken{0};
    constexpr int NUM_WAITERS = 8;

    std::vector<std::thread> waiters;
    waiters.reserve(NUM_WAITERS);
    for (int i = 0; i < NUM_WAITERS; ++i)
    {
        waiters.emplace_back([&] {
            uint32_t gen = ec.prepare_wait();
            ec.wait(gen);
            woken.fetch_add(1, std::memory_order_relaxed);
        });
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ec.notify_all();

    for (auto& t : waiters)
        t.join();
    EXPECT_EQ(woken.load(), NUM_WAITERS);
}

// ============================================================
// 独立实例不互相干扰
// ============================================================

TEST(EventCountTest, IndependentInstances)
{
    EventCount ec1, ec2;
    std::atomic<bool> woken1{false};
    std::atomic<bool> woken2{false};

    std::thread t1([&] {
        uint32_t gen = ec1.prepare_wait();
        ec1.wait(gen);
        woken1.store(true);
    });
    std::thread t2([&] {
        uint32_t gen = ec2.prepare_wait();
        ec2.wait(gen);
        woken2.store(true);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(10));

    ec1.notify_one();
    t1.join();
    EXPECT_TRUE(woken1.load());
    EXPECT_FALSE(woken2.load());

    ec2.notify_one();
    t2.join();
    EXPECT_TRUE(woken2.load());
}

// ============================================================
// 模拟 WorkerThread 三种空闲模式
// ============================================================

// LowPower: 无限期 wait，靠 notify 唤醒
TEST(EventCountTest, SimulateLowPowerMode)
{
    EventCount ec;
    std::atomic<int> executions{0};
    std::atomic<bool> work_ready{false};
    constexpr int ROUNDS = 5;

    std::thread worker([&] {
        for (int i = 0; i < ROUNDS; ++i)
        {
            // 双检模式
            uint32_t gen = ec.prepare_wait();
            if (work_ready.load(std::memory_order_acquire))
            {
                work_ready.store(false, std::memory_order_release);
                executions.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            ec.wait(gen);
            // 被唤醒后处理
            work_ready.store(false, std::memory_order_release);
            executions.fetch_add(1, std::memory_order_relaxed);
        }
    });

    for (int i = 0; i < ROUNDS; ++i)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        work_ready.store(true, std::memory_order_release);
        ec.notify_one();
    }

    worker.join();
    EXPECT_EQ(executions.load(), ROUNDS);
}

// Balanced: 短超时 wait_for
TEST(EventCountTest, SimulateBalancedModeTimeout)
{
    EventCount ec;
    uint32_t gen = ec.prepare_wait();
    auto start = std::chrono::steady_clock::now();
    bool ok = ec.wait_for(gen, std::chrono::milliseconds(5));
    auto elapsed = std::chrono::steady_clock::now() - start;

    EXPECT_FALSE(ok);
    EXPECT_GE(elapsed, std::chrono::milliseconds(4));
}

TEST(EventCountTest, SimulateBalancedModeWoken)
{
    EventCount ec;
    std::atomic<bool> result{false};

    std::thread worker([&] {
        uint32_t gen = ec.prepare_wait();
        bool ok = ec.wait_for(gen, std::chrono::milliseconds(500));
        result.store(ok, std::memory_order_release);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ec.notify_one();

    worker.join();
    EXPECT_TRUE(result.load());
}

// LowLatency: 自旋后短超时 wait_for
TEST(EventCountTest, SimulateLowLatencyMode)
{
    EventCount ec;
    std::atomic<int> executions{0};
    std::atomic<bool> work_ready{false};
    std::atomic<bool> worker_ready{false};

    std::thread worker([&] {
        uint32_t gen = ec.prepare_wait();
        if (work_ready.load(std::memory_order_acquire))
        {
            executions.fetch_add(1);
            return;
        }
        worker_ready.store(true, std::memory_order_release);
        // 短超时 wait_for（但足够长，等 main 线程设置 work_ready 并通知）
        ec.wait_for(gen, std::chrono::milliseconds(500));
        if (work_ready.load(std::memory_order_acquire))
        {
            executions.fetch_add(1);
        }
    });

    // 等 worker 进入等待状态后再通知
    while (!worker_ready.load(std::memory_order_acquire))
    {
        std::this_thread::yield();
    }
    work_ready.store(true, std::memory_order_release);
    ec.notify_one();

    worker.join();
    EXPECT_EQ(executions.load(), 1);
}

// ============================================================
// wait_for + 双检：防丢唤醒的标准模式
// ============================================================

TEST(EventCountTest, DoubleCheckPattern)
{
    EventCount ec;
    std::atomic<bool> work{false};
    std::atomic<int> executed{0};
    constexpr int ROUNDS = 50;

    std::thread worker([&] {
        for (int i = 0; i < ROUNDS; ++i)
        {
            uint32_t gen = ec.prepare_wait();
            // 双检
            if (work.load(std::memory_order_acquire))
            {
                work.store(false, std::memory_order_release);
                executed.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            // wait_for 带超时，即使通知丢失也会超时返回
            ec.wait_for(gen, std::chrono::milliseconds(500));
            if (work.load(std::memory_order_acquire))
            {
                work.store(false, std::memory_order_release);
                executed.fetch_add(1, std::memory_order_relaxed);
            }
        }
    });

    for (int i = 0; i < ROUNDS; ++i)
    {
        work.store(true, std::memory_order_release);
        ec.notify_one();
        // 让 worker 有足够时间处理
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    worker.join();
    EXPECT_EQ(executed.load(), ROUNDS);
}
