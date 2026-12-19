/// 线程池性能对比基准：Boost.Asio thread_pool vs bthread_pool
/// 需要系统提供 Boost.Asio 头文件（Ubuntu: sudo apt-get install libboost-dev），
/// 纯头文件无需链接库。CMake 检测到 Boost 时自动生成 bench_compare_pools 目标，
/// 或手动编译：
///   g++ -O3 -std=c++20 -pthread -I include -I <boost_include> \
///       test/compare_pools_benchmark.cpp build/libbthread_pool.a \
///       -o build/compare_pools_benchmark
/// 运行：./build/bench_compare_pools

#include "bthread_pool/thread_pool.h"
#include "bthread_pool/thread_pool_config.h"

#include <boost/asio/post.hpp>
#include <boost/asio/thread_pool.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace std::chrono;

// ============================================================
// 完成计数器 + 条件变量等待（避免忙等抢占 CPU）
// ============================================================
struct Completion
{
    std::atomic<size_t> done{0};
    size_t total{0};
    std::mutex mtx;
    std::condition_variable cv;

    explicit Completion(size_t n) : total(n) {}

    void hit()
    {
        if (done.fetch_add(1, std::memory_order_relaxed) + 1 == total)
        {
            std::lock_guard<std::mutex> lk(mtx);
            cv.notify_all();
        }
    }

    void wait()
    {
        std::unique_lock<std::mutex> lk(mtx);
        cv.wait(lk, [this] { return done.load(std::memory_order_acquire) == total; });
    }
};

struct EmptyTask
{
    Completion* c;
    void operator()() const { c->hit(); }
};

struct BusyTask
{
    Completion* c;
    uint32_t iters;
    void operator()() const
    {
        uint64_t acc = static_cast<uint64_t>(iters);
        for (uint32_t i = 1; i < iters; ++i)
            acc = acc * 6364136223846793005ULL + i;
        if (acc == 0xdeadbeefULL)  // 防止优化掉（几乎不可能命中）
            std::atomic_signal_fence(std::memory_order_seq_cst);
        c->hit();
    }
};

// ============================================================
// 结果打印
// ============================================================
struct Row
{
    std::string name;
    double ms;
    double throughput_mops;
    double ns_per_task;
};

void print_table(const std::string& title, const std::vector<Row>& rows)
{
    std::cout << "\n=== " << title << " ===\n";
    std::cout << std::left << std::setw(38) << "Implementation" << std::setw(12) << "Time(ms)"
              << std::setw(16) << "Throughput" << std::setw(14) << "ns/task" << "\n"
              << std::string(80, '-') << "\n";
    std::cout << std::fixed;
    for (const auto& r : rows)
    {
        std::ostringstream ss;
        ss << std::fixed << std::setprecision(2) << r.throughput_mops << " M/s";
        std::cout << std::left << std::setw(38) << r.name << std::setw(12) << std::setprecision(1)
                  << r.ms << std::setw(16) << ss.str() << std::setw(14) << std::setprecision(0)
                  << r.ns_per_task << "\n";
    }
    std::cout << std::defaultfloat;
}

Row make_row(const std::string& name, size_t tasks, steady_clock::duration d)
{
    double ms = duration<double, std::milli>(d).count();
    double ns = duration<double, std::nano>(d).count();
    return Row{name, ms, tasks / (ns / 1e3), ns / static_cast<double>(tasks)};
}

template <typename SubmitAll>
Row run_single_producer(const std::string& name, size_t workers, size_t tasks,
                        SubmitAll&& submit_all)
{
    Completion c(tasks);
    // 预热
    {
        Completion warm(workers * 1000);
        submit_all(warm, workers * 1000);
        warm.wait();
    }

    auto t0 = steady_clock::now();
    submit_all(c, tasks);
    c.wait();
    auto t1 = steady_clock::now();
    return make_row(name + " x" + std::to_string(workers) + "w", tasks, t1 - t0);
}

BThreadPool::ThreadPoolConfig make_pool_cfg(size_t workers, size_t queue_cap)
{
    BThreadPool::ThreadPoolConfig cfg;
    cfg.core_threads = workers;
    cfg.max_threads = workers;
    cfg.queue_capacity = queue_cap;
    cfg.local_queue_capacity = 4096;
    cfg.batch_size = 256;
    return cfg;
}

// ============================================================
// 空任务吞吐（单生产者）
// ============================================================
void bench_throughput(size_t workers, size_t tasks)
{
    std::vector<Row> rows;

    // --- Boost.Asio thread_pool（逐任务 post）---
    {
        boost::asio::thread_pool pool(workers);
        auto submit_all = [&](Completion& c, size_t n) {
            for (size_t i = 0; i < n; ++i)
                boost::asio::post(pool, [&c] { c.hit(); });
        };
        rows.push_back(run_single_producer("Boost.Asio thread_pool", workers, tasks, submit_all));
        pool.join();
    }

    // --- bthread_pool submit（逐任务提交 + future）---
    {
        BThreadPool::ThreadPool pool(make_pool_cfg(workers, tasks));
        auto submit_all = [&](Completion& c, size_t n) {
            for (size_t i = 0; i < n; ++i)
                static_cast<void>(pool.submit(EmptyTask{&c}));
        };
        rows.push_back(
            run_single_producer("bthread_pool submit per-task", workers, tasks, submit_all));
    }

    // --- bthread_pool submit_batch（fire-and-forget）---
    {
        BThreadPool::ThreadPool pool(make_pool_cfg(workers, tasks));
        auto submit_all = [&](Completion& c, size_t n) {
            std::vector<EmptyTask> batch(n, EmptyTask{&c});
            pool.submit_batch(batch.begin(), batch.end());
        };
        rows.push_back(
            run_single_producer("bthread_pool submit_batch", workers, tasks, submit_all));
    }

    print_table("Empty task throughput (1 producer, " + std::to_string(tasks) + " tasks)", rows);
}

// ============================================================
// 多生产者竞争
// ============================================================
void bench_multi_producer(size_t workers, size_t producers, size_t total_tasks)
{
    const size_t per = total_tasks / producers;
    const size_t actual = per * producers;
    std::vector<Row> rows;

    auto run = [&](const std::string& name, auto&& submit_range) {
        Completion c(actual);
        {
            Completion warm(workers * 1000);
            size_t wper = workers * 1000 / producers;
            std::vector<std::thread> ts;
            for (size_t p = 0; p < producers; ++p)
                ts.emplace_back([&, p, wper] { submit_range(warm, wper); });
            for (auto& t : ts)
                t.join();
            warm.wait();
        }
        auto t0 = steady_clock::now();
        std::vector<std::thread> ts;
        for (size_t p = 0; p < producers; ++p)
            ts.emplace_back([&] { submit_range(c, per); });
        for (auto& t : ts)
            t.join();
        c.wait();
        auto t1 = steady_clock::now();
        rows.push_back(
            make_row(name + " x" + std::to_string(workers) + "w/" + std::to_string(producers) + "p",
                     actual, t1 - t0));
    };

    {
        boost::asio::thread_pool pool(workers);
        run("Boost.Asio thread_pool", [&](Completion& c, size_t n) {
            for (size_t i = 0; i < n; ++i)
                boost::asio::post(pool, [&c] { c.hit(); });
        });
        pool.join();
    }
    {
        BThreadPool::ThreadPool pool(make_pool_cfg(workers, total_tasks));
        run("bthread_pool submit_batch", [&](Completion& c, size_t n) {
            std::vector<EmptyTask> batch(n, EmptyTask{&c});
            pool.submit_batch(batch.begin(), batch.end());
        });
    }

    print_table("Multi-producer contention (" + std::to_string(producers) + " producers, " +
                    std::to_string(actual) + " tasks)",
                rows);
}

// ============================================================
// 不同任务耗时（iters 轮乘加，从调度开销主导到计算主导）
// ============================================================
void bench_cpu_tasks(size_t workers, size_t tasks, uint32_t iters)
{
    std::vector<Row> rows;

    auto submit_all = [&](auto&& submit_one) {
        Completion c(tasks);
        {
            Completion warm(workers * 1000);
            for (size_t i = 0; i < workers * 1000; ++i)
                submit_one(BusyTask{&warm, iters});
            warm.wait();
        }
        auto t0 = steady_clock::now();
        for (size_t i = 0; i < tasks; ++i)
            submit_one(BusyTask{&c, iters});
        c.wait();
        auto t1 = steady_clock::now();
        return make_row("", tasks, t1 - t0);
    };

    {
        boost::asio::thread_pool pool(workers);
        Row r = submit_all([&](BusyTask t) { boost::asio::post(pool, [t] { t(); }); });
        r.name = "Boost.Asio thread_pool";
        rows.push_back(r);
        pool.join();
    }
    {
        BThreadPool::ThreadPool pool(make_pool_cfg(workers, tasks));
        Row r = submit_all([&](BusyTask t) { pool.submit_batch(&t, &t + 1); });
        r.name = "bthread_pool submit_batch";
        rows.push_back(r);
    }

    print_table("Light CPU task (" + std::to_string(workers) + "w, " + std::to_string(tasks) +
                    " tasks, " + std::to_string(iters) + " iters)",
                rows);
}

int main()
{
    size_t hw = std::thread::hardware_concurrency();
    std::cout << "Hardware concurrency: " << hw << ", tasks per throughput run: 400000\n";

    constexpr size_t TASKS = 400'000;

    bench_throughput(1, TASKS);
    bench_throughput(4, TASKS);
    bench_throughput(8, TASKS);
    bench_throughput(16, TASKS);

    bench_multi_producer(16, 4, TASKS);
    // 不同任务耗时（iters 轮乘加，从调度开销主导到计算主导）
    for (uint32_t iters : {0u, 100u, 1000u, 10000u, 100000u, 1000000u})
    {
        bench_cpu_tasks(16, 200'000, iters);
    }

    std::cout << "\nDone.\n";
    return 0;
}
