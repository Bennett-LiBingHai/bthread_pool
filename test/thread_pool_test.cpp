#include "bthread_pool/thread_pool.h"
#include "bthread_pool/thread_pool_config.h"
#include <atomic>
#include <chrono>
#include <gtest/gtest.h>
#include <thread>
#include <vector>

using namespace BThreadPool;

// ============================================================
// 基础 submit
// ============================================================

TEST(ThreadPoolTest, SubmitAndGetResult)
{
    ThreadPoolConfig config;
    config.core_threads = 2;
    ThreadPool pool(config);

    auto fut = pool.submit([](int x) { return x * 2; }, 21);
    EXPECT_EQ(fut.get(), 42);
}

TEST(ThreadPoolTest, SubmitVoidTask)
{
    ThreadPoolConfig config;
    config.core_threads = 2;
    ThreadPool pool(config);

    std::atomic<int> counter{0};
    auto fut = pool.submit([&counter] { counter.store(1); });
    fut.get();
    EXPECT_EQ(counter.load(), 1);
}

TEST(ThreadPoolTest, SubmitMultipleTasks)
{
    ThreadPoolConfig config;
    config.core_threads = 4;
    ThreadPool pool(config);

    constexpr int N = 100;
    std::atomic<int> counter{0};
    std::vector<OneshotFuture<void>> futures;
    futures.reserve(N);

    for (int i = 0; i < N; ++i)
    {
        futures.push_back(
            pool.submit([&counter] { counter.fetch_add(1, std::memory_order_relaxed); }));
    }

    for (auto& f : futures)
        f.get();
    EXPECT_EQ(counter.load(), N);
}

// ============================================================
// 优先级调度
// ============================================================

TEST(ThreadPoolTest, PriorityOrderSingleWorker)
{
    ThreadPoolConfig config;
    config.core_threads = 1;
    config.enable_work_stealing = false;
    ThreadPool pool(config);

    // 记录执行顺序：每个任务写入自己的优先级
    std::vector<Priority> order;
    std::mutex order_mtx;

    // 先用一个占位任务把唯一的 worker 钉在"正在执行"状态，再提交三个优先级任务。
    // 必须等 blocker 真的跑起来（blocker_running）才能提交：仅仅把它排进全局队列
    // 是不够的 —— worker 可能在 Low 入队后、High 入队前的一次 fetch_task 里把
    // [blocker, Low] 一起批量搬进本地队列，之后 fetch_task 的第 5 步（弹本地低优）
    // 会先于第 6 步（拉全局队列）执行，Low 就抢在仍留在全局队列的 High 前面跑掉。
    std::atomic<bool> blocker_running{false};
    std::atomic<bool> release{false};
    auto blocker = pool.submit([&blocker_running, &release] {
        blocker_running.store(true, std::memory_order_release);
        while (!release.load(std::memory_order_acquire))
        {
            std::this_thread::yield();
        }
    });

    // 此刻 worker 正在 blocker 里自旋，不会再碰全局队列，
    // 于是三个任务必然全部入队完毕后才被一起取出
    while (!blocker_running.load(std::memory_order_acquire))
    {
        std::this_thread::yield();
    }

    auto f_low = pool.submit_with_priority(Priority::Low, [&] {
        std::lock_guard<std::mutex> lock(order_mtx);
        order.push_back(Priority::Low);
    });

    auto f_normal = pool.submit_with_priority(Priority::Normal, [&] {
        std::lock_guard<std::mutex> lock(order_mtx);
        order.push_back(Priority::Normal);
    });

    auto f_high = pool.submit_with_priority(Priority::High, [&] {
        std::lock_guard<std::mutex> lock(order_mtx);
        order.push_back(Priority::High);
    });

    // 放行：worker 此时才开始挑选，三个优先级都在队列里
    release.store(true, std::memory_order_release);
    blocker.get();

    f_high.get();
    f_normal.get();
    f_low.get();

    ASSERT_EQ(order.size(), 3u);
    // 高优最先执行
    EXPECT_EQ(order[0], Priority::High);
}

// ============================================================
// 防饥饿：持续高优任务不会饿死低优
// ============================================================

TEST(ThreadPoolTest, StarvationPrevention)
{
    ThreadPoolConfig config;
    config.core_threads = 1;
    config.enable_work_stealing = false;
    ThreadPool pool(config);

    std::atomic<int> low_executed{0};
    std::atomic<int> high_count{0};
    std::atomic<bool> stop{false};

    // 后台持续提交高优任务（fire-and-forget，不需要 future）
    std::thread producer([&] {
        while (!stop.load(std::memory_order_acquire))
        {
            static_cast<void>(pool.submit_with_priority(
                Priority::High, [&] { high_count.fetch_add(1, std::memory_order_relaxed); }));
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    });

    // 提交几个低优任务
    for (int i = 0; i < 3; ++i)
    {
        static_cast<void>(pool.submit_with_priority(
            Priority::Low, [&] { low_executed.fetch_add(1, std::memory_order_relaxed); }));
    }

    // 等待低优任务执行（防饥饿保证每 10 个高优后检查一次低优）
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (low_executed.load() < 3 && std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    stop.store(true, std::memory_order_release);
    producer.join();

    EXPECT_EQ(low_executed.load(), 3)
        << "Starvation prevention failed: low-priority tasks were starved "
        << "(high_count=" << high_count.load() << ")";
}

// ============================================================
// 延迟任务
// ============================================================

TEST(ThreadPoolTest, DelayedTaskExecutedAfterDelay)
{
    ThreadPoolConfig config;
    config.core_threads = 2;
    ThreadPool pool(config);

    std::atomic<int> value{0};
    auto start = std::chrono::steady_clock::now();

    auto fut = pool.submit_delayed(std::chrono::milliseconds(200),
                                   [&] { value.store(1, std::memory_order_release); });

    // 100ms 时应该还未执行
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(value.load(std::memory_order_acquire), 0) << "Delayed task executed too early";

    fut.get();
    auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_EQ(value.load(), 1);
    EXPECT_GE(elapsed, std::chrono::milliseconds(180))
        << "Delayed task executed before delay expired";
}

TEST(ThreadPoolTest, DelayedTaskWithPriority)
{
    ThreadPoolConfig config;
    config.core_threads = 2;
    ThreadPool pool(config);

    std::atomic<int> value{0};
    auto fut = pool.submit_delayed(std::chrono::milliseconds(100),
                                   [&] { value.store(42, std::memory_order_release); });

    fut.get();
    EXPECT_EQ(value.load(), 42);
}

TEST(ThreadPoolTest, DelayedWithPriorityTaskExecutes)
{
    ThreadPoolConfig config;
    config.core_threads = 2;
    ThreadPool pool(config);

    std::atomic<int> value{0};
    auto fut =
        pool.submit_delayed_with_priority(std::chrono::milliseconds(100), Priority::High,
                                          [&] { value.store(7, std::memory_order_release); });

    fut.get();
    EXPECT_EQ(value.load(), 7);
}

// ============================================================
// 优雅停止 vs 快速停止
// ============================================================

TEST(ThreadPoolTest, GracefulShutdownCompletesAllTasks)
{
    ThreadPoolConfig config;
    config.core_threads = 2;
    config.queue_capacity = 1024;

    constexpr int N = 500;
    std::atomic<int> counter{0};
    {
        ThreadPool pool(config);
        for (int i = 0; i < N; ++i)
        {
            static_cast<void>(
                pool.submit([&counter] { counter.fetch_add(1, std::memory_order_relaxed); }));
        }
        pool.shutdown();
    }
    EXPECT_EQ(counter.load(), N);
}

TEST(ThreadPoolTest, FastShutdownMayDiscardTasks)
{
    ThreadPoolConfig config;
    config.core_threads = 1;
    config.queue_capacity = 256;

    std::atomic<int> counter{0};
    {
        ThreadPool pool(config);
        // 提交大量任务使队列饱和
        for (int i = 0; i < 1000; ++i)
        {
            try
            {
                static_cast<void>(pool.submit([&counter] {
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                    counter.fetch_add(1, std::memory_order_relaxed);
                }));
            }
            catch (const QueueFull&)
            {
                break;  // 队列满
            }
        }
        pool.shutdown_now();
    }
    // 快速停止后，必然有任务被丢弃
    EXPECT_LT(counter.load(), 1000) << "Fast shutdown should discard pending tasks";
    EXPECT_GT(counter.load(), 0) << "Some tasks should have executed before shutdown";
}

// ============================================================
// 多 worker 并发
// ============================================================

TEST(ThreadPoolTest, MultipleWorkersParallelExecution)
{
    ThreadPoolConfig config;
    config.core_threads = 4;
    ThreadPool pool(config);

    constexpr int N = 100;
    std::atomic<int> counter{0};

    auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < N; ++i)
    {
        static_cast<void>(pool.submit([&counter] {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            counter.fetch_add(1, std::memory_order_relaxed);
        }));
    }

    // 等待所有任务完成（轮询 counter）
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (counter.load() < N && std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    auto elapsed = std::chrono::steady_clock::now() - start;

    pool.shutdown();

    EXPECT_EQ(counter.load(), N);
    // 4 线程并行应远快于串行 N*10ms = 1000ms
    EXPECT_LT(elapsed, std::chrono::milliseconds(500))
        << "Parallel execution not fast enough, possible serialization";
}

// ============================================================
// 提交后手动获取异常
// ============================================================

TEST(ThreadPoolTest, SubmitThrowsWhenNotRunning)
{
    ThreadPoolConfig config;
    ThreadPool pool(config);
    pool.shutdown();

    // 断言具体类型而不是 std::runtime_error —— 这正是引入异常层次的目的：
    // 如果哪天这个抛出处被改成别的类型，测试要当场失败，而不是继续通过。
    EXPECT_THROW(pool.submit([] {}), NotRunning);
}

TEST(ThreadPoolTest, ExceptionPropagatedToFuture)
{
    ThreadPoolConfig config;
    config.core_threads = 1;
    ThreadPool pool(config);

    auto fut = pool.submit([]() -> int {
        throw std::runtime_error("test error");
        return 0;
    });

    EXPECT_THROW(fut.get(), std::runtime_error);
}

// ============================================================
// 任务数量较多时仍然正确
// ============================================================

TEST(ThreadPoolTest, HighVolumeSubmissions)
{
    ThreadPoolConfig config;
    config.core_threads = 8;
    config.queue_capacity = 4096;
    ThreadPool pool(config);

    constexpr int N = 5000;
    std::atomic<int> sum{0};

    for (int i = 0; i < N; ++i)
    {
        try
        {
            static_cast<void>(
                pool.submit([&sum, i] { sum.fetch_add(i, std::memory_order_relaxed); }));
        }
        catch (const QueueFull&)
        {
            // 队列满时重试
            std::this_thread::yield();
            --i;
        }
    }

    pool.shutdown();

    int expected = N * (N - 1) / 2;
    EXPECT_EQ(sum.load(), expected);
}

// ============================================================
// 统计
// ============================================================

TEST(ThreadPoolTest, StatsReflectCompletedTasks)
{
    ThreadPoolConfig config;
    config.core_threads = 2;
    ThreadPool pool(config);

    auto stats_before = pool.get_stats();
    EXPECT_EQ(stats_before.total_submitted, 0u);
    EXPECT_EQ(stats_before.total_completed, 0u);

    constexpr int N = 50;
    for (int i = 0; i < N; ++i)
    {
        pool.submit([] {}).get();
    }

    // WorkerThread::run_loop 的顺序是「执行任务体 → 累加 total_completed_」，
    // 而 future 在任务体内部就已就绪，所以 f.get() 返回时最后一笔计数可能尚未
    // 落账。这里等统计追上（普通构建下几乎瞬间，sanitizer 下会慢些）。
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (pool.get_stats().total_completed < static_cast<uint64_t>(N) &&
           std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    auto stats_after = pool.get_stats();
    EXPECT_GE(stats_after.total_submitted, static_cast<uint64_t>(N));
    EXPECT_GE(stats_after.total_completed, static_cast<uint64_t>(N));
}

// ============================================================
// 批量提交
// ============================================================

TEST(ThreadPoolTest, SubmitBatchBasic)
{
    ThreadPoolConfig config;
    config.core_threads = 4;
    config.queue_capacity = 4096;
    ThreadPool pool(config);

    constexpr int N = 1000;
    std::atomic<int> counter{0};

    std::vector<std::function<void()>> tasks;
    tasks.reserve(N);
    for (int i = 0; i < N; ++i)
    {
        tasks.emplace_back([&counter] { counter.fetch_add(1, std::memory_order_relaxed); });
    }

    pool.submit_batch(tasks.begin(), tasks.end());

    // 等待完成
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (counter.load() < N && std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    pool.shutdown();

    EXPECT_EQ(counter.load(), N);

    auto stats = pool.get_stats();
    EXPECT_GE(stats.total_batch_submissions, 1u);
}

// ============================================================
// 工作线程内提交子任务（enqueue_task 无锁路径）
// ============================================================

TEST(ThreadPoolTest, EnqueueTaskFromWorker)
{
    ThreadPoolConfig config;
    config.core_threads = 2;
    config.queue_capacity = 4096;
    ThreadPool pool(config);

    std::atomic<int> sub_count{0};

    // 提交主任务，在 worker 线程上下文中调用 enqueue_task 创建子任务
    auto fut = pool.submit([&pool, &sub_count] {
        // 在 worker 线程内，enqueue_task 通过 TLS 无锁定位当前 worker
        uint64_t id = 1;
        pool.enqueue_task(
            Task(id, [&sub_count] { sub_count.fetch_add(1, std::memory_order_relaxed); }));
    });

    fut.get();

    // 等待子任务也被执行
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (sub_count.load() < 1 && std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    pool.shutdown();

    EXPECT_EQ(sub_count.load(), 1);
}
