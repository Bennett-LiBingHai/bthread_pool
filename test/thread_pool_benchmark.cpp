/// ThreadPool 性能基准测试
/// 运行方式：./test_thread_pool_benchmark
/// 建议在 Release 模式下运行以获得准确结果

#include "bthread_pool/thread_pool.h"
#include "bthread_pool/thread_pool_config.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <random>
#include <sstream>
#include <thread>
#include <vector>

using namespace BThreadPool;

using namespace std::chrono;

// ============================================================
// 工具函数
// ============================================================

/// 格式化输出，对齐居中
std::string format_num(double val)
{
    if (val < 1000)
        return std::to_string(static_cast<int>(val));
    std::ostringstream ss;
    if (val < 1'000'000)
        ss << std::fixed << std::setprecision(1) << val / 1000.0 << "K";
    else if (val < 1'000'000'000)
        ss << std::fixed << std::setprecision(1) << val / 1'000'000.0 << "M";
    else
        ss << std::fixed << std::setprecision(1) << val / 1'000'000'000.0 << "G";
    return ss.str();
}

std::string format_dur(double us)
{
    if (us < 1000)
        return std::to_string(static_cast<int>(us)) + " µs";
    if (us < 1'000'000)
        return std::to_string(static_cast<int>(us / 1000)) + " ms";
    std::ostringstream ss;
    ss << std::fixed << std::setprecision(2) << us / 1'000'000.0 << " s";
    return ss.str();
}

struct BenchResult
{
    std::string name;
    size_t total_tasks;
    double elapsed_us;
    double tasks_per_sec;
    double avg_latency_us;
    double p50_us = -1;  // -1 表示无逐任务延时数据
    double p95_us = -1;
    double p99_us = -1;
};

void print_header()
{
    std::cout << std::left << std::setw(36) << "Benchmark" << std::setw(10) << "Tasks"
              << std::setw(14) << "Time" << std::setw(16) << "Throughput" << std::setw(14)
              << "Avg Lat" << std::setw(12) << "P50" << std::setw(12) << "P95" << std::setw(12)
              << "P99"
              << "\n"
              << std::string(126, '-') << std::endl;
}

void print_result(const BenchResult& r)
{
    auto fmt = [&](double val, bool has_data) -> std::string {
        if (!has_data)
            return "-";
        return format_dur(val);
    };
    bool has_pct = r.p50_us >= 0;
    std::cout << std::left << std::setw(36) << r.name << std::setw(10) << format_num(r.total_tasks)
              << std::setw(14) << format_dur(r.elapsed_us) << std::setw(16)
              << (format_num(r.tasks_per_sec) + "/s") << std::setw(14)
              << format_dur(r.avg_latency_us) << std::setw(12) << fmt(r.p50_us, has_pct)
              << std::setw(12) << fmt(r.p95_us, has_pct) << std::setw(12) << fmt(r.p99_us, has_pct)
              << std::endl;
}

/// 从延迟样本计算百分位
void compute_percentiles(std::vector<double>& samples, BenchResult& r)
{
    if (samples.empty())
        return;
    std::sort(samples.begin(), samples.end());
    auto pct = [&](double p) -> double {
        size_t idx = static_cast<size_t>(p / 100.0 * (samples.size() - 1));
        return samples[std::min(idx, samples.size() - 1)];
    };
    r.p50_us = pct(50);
    r.p95_us = pct(95);
    r.p99_us = pct(99);
}

// ============================================================
// 1. 纯吞吐量 — 空任务（无锁争用测量）
// ============================================================

void bench_throughput_empty(size_t num_workers, size_t num_tasks)
{
    ThreadPoolConfig config;
    config.core_threads = num_workers;
    config.max_threads = num_workers;
    config.queue_capacity = std::max(config.queue_capacity, num_tasks);
    config.local_queue_capacity = 4096;
    config.batch_size = 256;
    ThreadPool pool(config);

    std::atomic<size_t> counter{0};
    std::vector<OneshotFuture<void>> futures;
    futures.reserve(num_tasks);

    auto t0 = steady_clock::now();
    for (size_t i = 0; i < num_tasks; ++i)
    {
        futures.push_back(
            pool.submit([&counter] { counter.fetch_add(1, std::memory_order_relaxed); }));
    }
    for (auto& f : futures)
        f.get();
    auto t1 = steady_clock::now();

    pool.shutdown();

    BenchResult r;
    r.name = "EmptyTask x" + std::to_string(num_workers) + "w";
    r.total_tasks = num_tasks;
    r.elapsed_us = static_cast<double>(duration_cast<microseconds>(t1 - t0).count());
    r.tasks_per_sec = num_tasks / (r.elapsed_us / 1'000'000.0);
    r.avg_latency_us = r.elapsed_us / num_tasks;
    print_result(r);
}

// ============================================================
// 2. 负载下延迟分布 — 多提交者并发，逐任务记录 submit→完成 延时
// ============================================================

void bench_latency_under_load(size_t num_workers, size_t num_submitters, size_t total_tasks)
{
    ThreadPoolConfig config;
    config.core_threads = num_workers;
    config.max_threads = num_workers;
    config.queue_capacity = 65536;
    config.local_queue_capacity = 4096;
    config.batch_size = 256;
    ThreadPool pool(config);

    std::vector<double> latencies_us(total_tasks);
    std::atomic<size_t> task_idx{0};
    std::atomic<size_t> done_count{0};

    size_t tasks_per = total_tasks / num_submitters;
    size_t remainder = total_tasks % num_submitters;

    auto submit_fn = [&](size_t n) {
        for (size_t i = 0; i < n; ++i)
        {
            auto t_submit = steady_clock::now();
            size_t idx = task_idx.fetch_add(1, std::memory_order_relaxed);
            static_cast<void>(pool.submit([&latencies_us, &done_count, idx, t_submit] {
                // 空任务，仅测调度延迟
                auto t_done = steady_clock::now();
                latencies_us[idx] =
                    static_cast<double>(duration_cast<microseconds>(t_done - t_submit).count());
                done_count.fetch_add(1, std::memory_order_relaxed);
            }));
        }
    };

    std::vector<std::thread> submitters;
    submitters.reserve(num_submitters);

    auto t0 = steady_clock::now();
    for (size_t i = 0; i < num_submitters; ++i)
    {
        size_t n = tasks_per + (i < remainder ? 1 : 0);
        submitters.emplace_back(submit_fn, n);
    }
    for (auto& t : submitters)
        t.join();

    // 等待所有任务完成
    auto deadline = steady_clock::now() + seconds(30);
    while (done_count.load() < total_tasks && steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(milliseconds(1));
    }
    auto t1 = steady_clock::now();

    pool.shutdown();

    BenchResult r;
    r.name =
        "LatencyLoad x" + std::to_string(num_workers) + "w/" + std::to_string(num_submitters) + "s";
    r.total_tasks = total_tasks;
    r.elapsed_us = static_cast<double>(duration_cast<microseconds>(t1 - t0).count());
    r.tasks_per_sec = total_tasks / (r.elapsed_us / 1'000'000.0);
    r.avg_latency_us = r.elapsed_us / total_tasks;
    compute_percentiles(latencies_us, r);
    print_result(r);
}

// ============================================================
// 3. 多提交者并发 — N 个线程同时 submit
// ============================================================

void bench_multi_submitter(size_t num_workers, size_t num_submitters, size_t tasks_per_submitter)
{
    ThreadPoolConfig config;
    config.core_threads = num_workers;
    config.max_threads = num_workers;
    config.queue_capacity = 65536;
    config.local_queue_capacity = 4096;
    config.batch_size = 256;
    ThreadPool pool(config);

    std::atomic<size_t> counter{0};
    size_t total = num_submitters * tasks_per_submitter;

    auto submit_fn = [&pool, &counter, tasks_per_submitter] {
        for (size_t i = 0; i < tasks_per_submitter; ++i)
        {
            pool.submit([&counter] { counter.fetch_add(1, std::memory_order_relaxed); }).get();
        }
    };

    std::vector<std::thread> submitters;
    submitters.reserve(num_submitters);

    auto t0 = steady_clock::now();
    for (size_t i = 0; i < num_submitters; ++i)
    {
        submitters.emplace_back(submit_fn);
    }
    for (auto& t : submitters)
        t.join();
    auto t1 = steady_clock::now();

    pool.shutdown();

    BenchResult r;
    r.name = "Submit" + std::to_string(num_submitters) + "x" +
             std::to_string(static_cast<int>(tasks_per_submitter)) + " w" +
             std::to_string(num_workers);
    r.total_tasks = total;
    r.elapsed_us = static_cast<double>(duration_cast<microseconds>(t1 - t0).count());
    r.tasks_per_sec = total / (r.elapsed_us / 1'000'000.0);
    r.avg_latency_us = r.elapsed_us / total;
    print_result(r);
}

// ============================================================
// 4. 工作窃取效果 — 混合长短任务
// ============================================================

void bench_work_stealing(size_t num_workers, size_t num_tasks)
{
    // 一半极短任务，一半较长任务（模拟不均匀负载）
    size_t short_tasks = num_tasks / 2;
    size_t long_tasks = num_tasks - short_tasks;

    {
        ThreadPoolConfig config;
        config.core_threads = num_workers;
        config.max_threads = num_workers;
        config.enable_work_stealing = true;
        config.queue_capacity = std::max(config.queue_capacity, num_tasks);
        config.local_queue_capacity = 4096;
        config.batch_size = 256;
        ThreadPool pool(config);

        std::atomic<size_t> counter{0};

        auto t0 = steady_clock::now();

        // 先提交长任务（会先进入队列）
        for (size_t i = 0; i < long_tasks; ++i)
        {
            static_cast<void>(pool.submit([&counter] {
                std::this_thread::sleep_for(microseconds(500));
                counter.fetch_add(1, std::memory_order_relaxed);
            }));
        }
        // 再提交短任务
        for (size_t i = 0; i < short_tasks; ++i)
        {
            static_cast<void>(
                pool.submit([&counter] { counter.fetch_add(1, std::memory_order_relaxed); }));
        }

        // 等所有任务完成
        auto deadline = steady_clock::now() + seconds(30);
        while (counter.load() < num_tasks && steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(milliseconds(1));
        }
        auto t1 = steady_clock::now();

        pool.shutdown();

        BenchResult r;
        r.name = "StealON x" + std::to_string(num_workers) + "w";
        r.total_tasks = num_tasks;
        r.elapsed_us = static_cast<double>(duration_cast<microseconds>(t1 - t0).count());
        r.tasks_per_sec = num_tasks / (r.elapsed_us / 1'000'000.0);
        r.avg_latency_us = r.elapsed_us / num_tasks;
        print_result(r);
    }

    // 对比：关闭窃取
    {
        ThreadPoolConfig config;
        config.core_threads = num_workers;
        config.max_threads = num_workers;
        config.enable_work_stealing = false;
        config.queue_capacity = std::max(config.queue_capacity, num_tasks);
        config.local_queue_capacity = 4096;
        config.batch_size = 256;
        ThreadPool pool(config);

        std::atomic<size_t> counter{0};

        auto t0 = steady_clock::now();

        for (size_t i = 0; i < long_tasks; ++i)
        {
            static_cast<void>(pool.submit([&counter] {
                std::this_thread::sleep_for(microseconds(500));
                counter.fetch_add(1, std::memory_order_relaxed);
            }));
        }
        for (size_t i = 0; i < short_tasks; ++i)
        {
            static_cast<void>(
                pool.submit([&counter] { counter.fetch_add(1, std::memory_order_relaxed); }));
        }

        auto deadline = steady_clock::now() + seconds(30);
        while (counter.load() < num_tasks && steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(milliseconds(1));
        }
        auto t1 = steady_clock::now();

        pool.shutdown();

        BenchResult r;
        r.name = "StealOFF x" + std::to_string(num_workers) + "w";
        r.total_tasks = num_tasks;
        r.elapsed_us = static_cast<double>(duration_cast<microseconds>(t1 - t0).count());
        r.tasks_per_sec = num_tasks / (r.elapsed_us / 1'000'000.0);
        r.avg_latency_us = r.elapsed_us / num_tasks;
        print_result(r);
    }
}

// ============================================================
// 5. 优先级吞吐量对比
// ============================================================

void bench_priority_throughput(size_t num_workers, size_t num_tasks)
{
    ThreadPoolConfig config;
    config.core_threads = num_workers;
    config.max_threads = num_workers;
    config.queue_capacity = std::max(config.queue_capacity, num_tasks * 3);
    config.local_queue_capacity = 4096;
    config.batch_size = 256;
    ThreadPool pool(config);

    std::atomic<size_t> high_count{0}, normal_count{0}, low_count{0};
    std::atomic<size_t> high_done{0}, normal_done{0}, low_done{0};

    auto t0 = steady_clock::now();
    for (size_t i = 0; i < num_tasks; ++i)
    {
        Priority p = (i % 3 == 0)   ? Priority::Low
                     : (i % 3 == 1) ? Priority::Normal
                                    : Priority::High;
        switch (p)
        {
        case Priority::High:
            high_count++;
            break;
        case Priority::Normal:
            normal_count++;
            break;
        case Priority::Low:
            low_count++;
            break;
        }
        static_cast<void>(pool.submit_with_priority(p, [&high_done, &normal_done, &low_done, p] {
            switch (p)
            {
            case Priority::High:
                high_done++;
                break;
            case Priority::Normal:
                normal_done++;
                break;
            case Priority::Low:
                low_done++;
                break;
            }
        }));
    }

    auto deadline = steady_clock::now() + seconds(10);
    size_t total = high_count + normal_count + low_count;
    while ((high_done + normal_done + low_done) < total && steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(milliseconds(1));
    }
    auto t1 = steady_clock::now();

    pool.shutdown();

    BenchResult r;
    r.name = "Priority x" + std::to_string(num_workers) + "w";
    r.total_tasks = total;
    r.elapsed_us = static_cast<double>(duration_cast<microseconds>(t1 - t0).count());
    r.tasks_per_sec = total / (r.elapsed_us / 1'000'000.0);
    r.avg_latency_us = r.elapsed_us / total;

    std::cout << "\n  [Priority breakdown] H:" << high_done.load() << " N:" << normal_done.load()
              << " L:" << low_done.load() << std::endl;
    print_result(r);
}

// ============================================================
// 6. 延迟任务 — TimeWheel 开销
// ============================================================

void bench_delayed_tasks(size_t num_workers, size_t num_tasks, size_t delay_ms)
{
    ThreadPoolConfig config;
    config.core_threads = num_workers;
    config.max_threads = num_workers;
    config.queue_capacity = std::max(config.queue_capacity, num_tasks);
    config.time_wheel_slots = static_cast<size_t>(std::max(delay_ms + 100, 1000UL));
    config.time_wheel_tick_ms = 10;  // 更细粒度
    ThreadPool pool(config);

    std::atomic<size_t> counter{0};

    auto t0 = steady_clock::now();
    for (size_t i = 0; i < num_tasks; ++i)
    {
        static_cast<void>(pool.submit_delayed(milliseconds(delay_ms), [&counter] {
            counter.fetch_add(1, std::memory_order_relaxed);
        }));
    }

    auto deadline = steady_clock::now() + seconds(30);
    while (counter.load() < num_tasks && steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(milliseconds(1));
    }
    auto t1 = steady_clock::now();

    pool.shutdown();

    BenchResult r;
    r.name = "Delay" + std::to_string(delay_ms) + "ms x" + std::to_string(num_workers) + "w";
    r.total_tasks = num_tasks;
    r.elapsed_us = static_cast<double>(duration_cast<microseconds>(t1 - t0).count());
    r.tasks_per_sec = num_tasks / (r.elapsed_us / 1'000'000.0);
    r.avg_latency_us = r.elapsed_us / num_tasks;
    print_result(r);
}

// ============================================================
// 7. 大数据量 — 任务参数大小影响
// ============================================================

void bench_data_size(size_t num_workers, size_t num_tasks, size_t data_size)
{
    ThreadPoolConfig config;
    config.core_threads = num_workers;
    config.max_threads = num_workers;
    config.queue_capacity = std::max(config.queue_capacity, num_tasks);
    config.local_queue_capacity = 4096;
    config.batch_size = 256;
    ThreadPool pool(config);

    // 每个任务携带 data_size 字节的 vector
    std::atomic<size_t> sum{0};
    std::vector<OneshotFuture<void>> futures;
    futures.reserve(num_tasks);

    auto t0 = steady_clock::now();
    for (size_t i = 0; i < num_tasks; ++i)
    {
        futures.push_back(pool.submit([&sum, data_size] {
            // 分配 + 释放 data_size 字节
            std::vector<char> data(data_size, 'x');
            sum.fetch_add(data.size(), std::memory_order_relaxed);
        }));
    }
    for (auto& f : futures)
        f.get();
    auto t1 = steady_clock::now();

    pool.shutdown();

    BenchResult r;
    r.name = "Data" + format_num(data_size) + "B x" + std::to_string(num_workers) + "w";
    r.total_tasks = num_tasks;
    r.elapsed_us = static_cast<double>(duration_cast<microseconds>(t1 - t0).count());
    r.tasks_per_sec = num_tasks / (r.elapsed_us / 1'000'000.0);
    r.avg_latency_us = r.elapsed_us / num_tasks;
    print_result(r);
}

// ============================================================
// 8. 弹性扩容 — 负载突增响应
// ============================================================

void bench_elastic_scale()
{
    ThreadPoolConfig config;
    config.core_threads = 2;
    config.max_threads = 8;
    config.queue_capacity = 1024;
    config.scale_cooldown = milliseconds(100);  // 短冷却用于测试
    config.idle_timeout = milliseconds(500);
    ThreadPool pool(config);

    constexpr size_t N = 5000;
    std::atomic<size_t> counter{0};

    // 以超出核心线程处理能力的速率提交
    auto t0 = steady_clock::now();
    for (size_t i = 0; i < N; ++i)
    {
        static_cast<void>(pool.submit([&counter] {
            std::this_thread::sleep_for(milliseconds(1));  // 模拟有实际工作的任务
            counter.fetch_add(1, std::memory_order_relaxed);
        }));
    }

    auto deadline = steady_clock::now() + seconds(30);
    while (counter.load() < N && steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(milliseconds(10));
    }
    auto t1 = steady_clock::now();

    auto stats = pool.get_stats();
    pool.shutdown();

    BenchResult r;
    r.name = "Elastic 2→8w";
    r.total_tasks = N;
    r.elapsed_us = static_cast<double>(duration_cast<microseconds>(t1 - t0).count());
    r.tasks_per_sec = N / (r.elapsed_us / 1'000'000.0);
    r.avg_latency_us = r.elapsed_us / N;

    std::cout << "\n  [Scale] peak_active=" << stats.active_workers
              << " total_workers=" << stats.total_workers << " submitted=" << stats.total_submitted
              << " completed=" << stats.total_completed << std::endl;
    print_result(r);
}

// ============================================================
// 9. 批量提交 — submit_batch vs 单任务 submit 吞吐对比
// ============================================================

void bench_submit_batch(size_t num_workers, size_t num_tasks)
{
    // 准备 lambda 列表
    std::atomic<size_t> counter1{0};
    std::vector<std::function<void()>> tasks;
    tasks.reserve(num_tasks);
    for (size_t i = 0; i < num_tasks; ++i)
    {
        tasks.emplace_back([&counter1] { counter1.fetch_add(1, std::memory_order_relaxed); });
    }

    // submit_batch
    {
        ThreadPoolConfig config;
        config.core_threads = num_workers;
        config.max_threads = num_workers;
        config.queue_capacity = std::max(config.queue_capacity, num_tasks);
        config.local_queue_capacity = 4096;
        config.batch_size = 256;
        ThreadPool pool(config);

        std::atomic<size_t> counter{0};
        // 重建 tasks（每个池子独立的 counter 引用）
        std::vector<std::function<void()>> batch_tasks;
        batch_tasks.reserve(num_tasks);
        for (size_t i = 0; i < num_tasks; ++i)
        {
            batch_tasks.emplace_back(
                [&counter] { counter.fetch_add(1, std::memory_order_relaxed); });
        }

        auto t0 = steady_clock::now();
        pool.submit_batch(batch_tasks.begin(), batch_tasks.end());
        auto t_submit_done = steady_clock::now();

        // 等待完成
        auto deadline = steady_clock::now() + seconds(30);
        while (counter.load() < num_tasks && steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(milliseconds(1));
        }
        auto t1 = steady_clock::now();

        pool.shutdown();

        BenchResult r;
        r.name = "SubmitBatch x" + std::to_string(num_workers) + "w";
        r.total_tasks = num_tasks;
        r.elapsed_us = static_cast<double>(duration_cast<microseconds>(t1 - t0).count());
        r.tasks_per_sec = num_tasks / (r.elapsed_us / 1'000'000.0);
        r.avg_latency_us = (t1 - t0).count() / 1000.0 / num_tasks;
        print_result(r);

        std::cout << "  [Batch] submit-only: "
                  << duration_cast<microseconds>(t_submit_done - t0).count() << " µs" << std::endl;
    }
}

int main()
{
    try
    {
        auto hw = std::thread::hardware_concurrency();
        std::cout << "ThreadPool Benchmark (hardware_concurrency=" << hw << ")\n" << std::endl;

        print_header();

        // 1. 吞吐量（不同 worker 数）
        bench_throughput_empty(1, 100'000);
        bench_throughput_empty(2, 100'000);
        bench_throughput_empty(4, 500'000);
        bench_throughput_empty(8, 500'000);

        // 2. 负载下延迟分布（多提交者并发，逐任务记录延时）
        bench_latency_under_load(4, 4, 40'000);

        // 3. 多提交者并发
        bench_multi_submitter(4, 1, 50'000);
        bench_multi_submitter(4, 4, 12'500);
        bench_multi_submitter(4, 8, 6'250);

        // 4. 工作窃取（开 vs 关）
        bench_work_stealing(4, 1000);

        // 5. 优先级吞吐量
        bench_priority_throughput(4, 30'000);

        // 6. 延迟任务
        bench_delayed_tasks(2, 1000, 100);

        // 7. 不同数据大小
        bench_data_size(4, 20'000, 0);
        bench_data_size(4, 20'000, 256);
        bench_data_size(4, 20'000, 4096);

        // 8. 弹性扩容
        bench_elastic_scale();

        // 9. 批量提交
        bench_submit_batch(4, 100'000);

        std::cout << "\nDone." << std::endl;
        return 0;
    }
    catch (const std::exception& e)
    {
        std::cerr << "Benchmark aborted: " << e.what() << std::endl;
        return 1;
    }
}
