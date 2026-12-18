#pragma once

#include "bthread_pool/event_count.h"
#include "bthread_pool/exception.h"
#include "bthread_pool/mpmc_queue.h"
#include "bthread_pool/oneshot_promise.h"
#include "bthread_pool/task.h"
#include "bthread_pool/thread_pool_config.h"
#include "bthread_pool/thread_pool_stats.h"
#include "bthread_pool/time_wheel.h"
#include "bthread_pool/work_stealing_queue.h"
#include "bthread_pool/worker_thread.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <vector>

namespace BThreadPool
{
/// 线程池主类。
///
/// 核心特性：
///   - 三级优先级调度（High / Normal / Low）带防饥饿机制
///   - Chase-Lev 工作窃取（SPSC 本地队列 + MPMC 全局队列）
///   - 弹性扩缩容（根据全局队列利用率自动增减 worker）
///   - 时间轮延迟调度（submit_delayed）
///   - OneshotPromise（1 次堆分配，futex 同步）替代 std::promise
///   - 批量提交（submit_batch，fire-and-forget）
///   - SBO 类型擦除 Task（64 字节缓冲，lambda 常在栈上）
///   - EventCount 唤醒（futex 实现，空闲时无内核切换）
///
/// 使用示例：
/// @code
///   ThreadPoolConfig cfg;
///   cfg.core_threads = 4;
///   ThreadPool pool(cfg);
///
///   // 普通任务，返回 OneshotFuture
///   auto fut = pool.submit([](int x) { return x * 2; }, 21);
///   int result = fut.get();  // 42
///
///   // 优先级任务 + 批量提交
///   pool.submit_with_priority(Priority::High, []{ ... });
///   pool.submit_batch(tasks.begin(), tasks.end());
///
///   // 延迟任务
///   pool.submit_delayed(std::chrono::seconds(1), []{ ... });
/// @endcode
class ThreadPool
{
public:
    /// 使用配置构造线程池，自动创建工作线程并启动。
    explicit ThreadPool(const ThreadPoolConfig& config);

    ~ThreadPool();

    // 禁止复制和移动
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;
    ThreadPool(ThreadPool&&) = delete;
    ThreadPool& operator=(ThreadPool&&) = delete;

    // ========== 任务提交接口（模板，header-only）==========

    /// 提交一个普通任务，返回 OneshotFuture 用于获取结果。
    /// @tparam F    可调用对象类型
    /// @tparam Args 参数类型
    /// @param func  可调用对象
    /// @param args  参数
    /// @return OneshotFuture，调用方可阻塞等待结果
    /// @throws NotRunning 如果线程池未运行；QueueFull 如果队列满
    template <typename F, typename... Args>
    [[nodiscard]] auto submit(F&& func,
                              Args&&... args) -> OneshotFuture<std::invoke_result_t<F, Args...>>
    {
        using R = std::invoke_result_t<F, Args...>;

        if (!running_.load(std::memory_order_acquire))
        {
            throw NotRunning{};
        }

        // OneshotPromise: 1 次堆分配 + EventCount(futex)，替代 std::promise
        OneshotPromise<R> promise;
        auto future = promise.get_future();

        auto callable = [promise = std::move(promise), func = std::forward<F>(func),
                         ... args = std::forward<Args>(args)]() mutable {
            try
            {
                if constexpr (std::is_void_v<R>)
                {
                    func(std::forward<Args>(args)...);
                    promise.set_value();
                }
                else
                {
                    promise.set_value(func(std::forward<Args>(args)...));
                }
            }
            catch (...)
            {
                promise.set_exception(std::current_exception());
            }
        };

        uint64_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
        Task task(id, std::move(callable));

        // 直接入全局队列。不推入 worker 本地队列的原因是：
        // WorkStealingQueue 为 Chase-Lev SPSC 队列，push 只能由 owner 单生产者调用。
        // 外部线程与 worker 线程（distribute_batch）并发 push 会导致 tail_ 竞争。
        // Worker 在 fetch_task() 中批量从全局队列拉取并按优先级分发到本地队列。
        if (!enqueue_global(std::move(task)))
        {
            total_rejected_.fetch_add(1, std::memory_order_relaxed);
            throw QueueFull{};
        }

        total_submitted_.fetch_add(1, std::memory_order_relaxed);
        // 只在队列较空时唤醒 worker（刚入队后 size∈[1,notify_threshold]），
        // 队列已有积压时 worker 必然在忙，无需 syscall。
        // workers 用 100µs 定时等，极偶尔漏唤醒最多多等 100µs。
        if (auto s = global_queue_.size(); 0 < s && s <= config_.notify_threshold)
        {
            total_notifications_.fetch_add(1, std::memory_order_relaxed);
            event_.notify_one();
        }
        return future;
    }

    /// 提交带优先级的任务，worker 按 High → Normal → Low 顺序调度。
    /// @tparam F    可调用对象类型
    /// @tparam Args 参数类型
    /// @param priority 任务优先级
    /// @param func  可调用对象
    /// @param args  参数
    /// @return OneshotFuture
    template <typename F, typename... Args>
    [[nodiscard]] auto submit_with_priority(Priority priority, F&& func, Args&&... args)
        -> OneshotFuture<std::invoke_result_t<F, Args...>>
    {
        using R = std::invoke_result_t<F, Args...>;

        if (!running_.load(std::memory_order_acquire))
        {
            throw NotRunning{};
        }

        OneshotPromise<R> promise;
        auto future = promise.get_future();

        auto callable = [promise = std::move(promise), func = std::forward<F>(func),
                         ... args = std::forward<Args>(args)]() mutable {
            try
            {
                if constexpr (std::is_void_v<R>)
                {
                    func(std::forward<Args>(args)...);
                    promise.set_value();
                }
                else
                {
                    promise.set_value(func(std::forward<Args>(args)...));
                }
            }
            catch (...)
            {
                promise.set_exception(std::current_exception());
            }
        };

        uint64_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
        Task task(id, std::move(callable), priority);

        // 直接入全局队列（原因同 submit()，避免 SPSC 多生产者竞争）
        if (!enqueue_global(std::move(task)))
        {
            total_rejected_.fetch_add(1, std::memory_order_relaxed);
            throw QueueFull{};
        }

        total_submitted_.fetch_add(1, std::memory_order_relaxed);
        if (auto s = global_queue_.size(); 0 < s && s <= config_.notify_threshold)
        {
            total_notifications_.fetch_add(1, std::memory_order_relaxed);
            event_.notify_one();
        }
        return future;
    }

    /// 提交延迟任务，由 TimeWheel 到点后推入全局队列执行。
    /// @tparam F    可调用对象类型
    /// @tparam Args 参数类型
    /// @param delay 延迟时长
    /// @param func  可调用对象
    /// @param args  参数
    /// @return OneshotFuture
    template <typename F, typename... Args>
    [[nodiscard]] auto submit_delayed(std::chrono::milliseconds delay, F&& func, Args&&... args)
        -> OneshotFuture<std::invoke_result_t<F, Args...>>
    {
        using R = std::invoke_result_t<F, Args...>;

        if (!running_.load(std::memory_order_acquire))
        {
            throw NotRunning{};
        }

        OneshotPromise<R> promise;
        auto future = promise.get_future();

        auto callable = [promise = std::move(promise), func = std::forward<F>(func),
                         ... args = std::forward<Args>(args)]() mutable {
            try
            {
                if constexpr (std::is_void_v<R>)
                {
                    func(std::forward<Args>(args)...);
                    promise.set_value();
                }
                else
                {
                    promise.set_value(func(std::forward<Args>(args)...));
                }
            }
            catch (...)
            {
                promise.set_exception(std::current_exception());
            }
        };

        uint64_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
        Task task(id, std::move(callable), Priority::Normal);

        total_submitted_.fetch_add(1, std::memory_order_relaxed);
        time_wheel_.add_task(delay, std::move(task));
        return future;
    }

    /// 提交带优先级的延迟任务：到期后按 priority 进入调度队列。
    /// 时间轮精度与有效范围同 submit_delayed（粒度 time_wheel_tick_ms，窗口
    /// time_wheel_slots × time_wheel_tick_ms）。
    /// @tparam F    可调用对象类型
    /// @tparam Args 参数类型
    /// @param delay    延迟时长
    /// @param priority 任务优先级
    /// @param func     可调用对象
    /// @param args     参数
    /// @return OneshotFuture
    template <typename F, typename... Args>
    [[nodiscard]] auto submit_delayed_with_priority(std::chrono::milliseconds delay,
                                                    Priority priority, F&& func, Args&&... args)
        -> OneshotFuture<std::invoke_result_t<F, Args...>>
    {
        using R = std::invoke_result_t<F, Args...>;

        if (!running_.load(std::memory_order_acquire))
        {
            throw NotRunning{};
        }

        OneshotPromise<R> promise;
        auto future = promise.get_future();

        auto callable = [promise = std::move(promise), func = std::forward<F>(func),
                         ... args = std::forward<Args>(args)]() mutable {
            try
            {
                if constexpr (std::is_void_v<R>)
                {
                    func(std::forward<Args>(args)...);
                    promise.set_value();
                }
                else
                {
                    promise.set_value(func(std::forward<Args>(args)...));
                }
            }
            catch (...)
            {
                promise.set_exception(std::current_exception());
            }
        };

        uint64_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
        Task task(id, std::move(callable), priority);

        total_submitted_.fetch_add(1, std::memory_order_relaxed);
        time_wheel_.add_task(delay, std::move(task));
        return future;
    }

    // ========== 批量提交（省略 promise/future，纯 fire-and-forget）==========

    /// 批量提交任务，不返回 future。
    /// 以迭代器区间 [first, last) 输入，所有任务共享一次 notify。
    /// 适用场景：大量计算密集型任务、数据并行处理。
    /// @tparam Iterator  前向迭代器，解引用得到可调用对象（void()）
    /// @param first      起始迭代器
    /// @param last       结束迭代器
    /// @throws NotRunning 如果线程池未运行；QueueFull 如果队列满
    template <typename Iterator>
    void submit_batch(Iterator first, Iterator last)
    {
        static_assert(
            std::is_invocable_r_v<void, decltype(*first)>,
            "submit_batch: iterator must dereference to a callable with signature void()");

        if (!running_.load(std::memory_order_acquire))
        {
            throw NotRunning{};
        }

        size_t count = 0;
        for (auto it = first; it != last; ++it)
        {
            uint64_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
            Task task(id, *it);

            if (!global_queue_.enqueue(std::move(task)))
            {
                // 上一次 std::move 只是绑定到 enqueue 的右值引用形参；按
                // MPMCQueue::enqueue 的契约，入队失败时不消费 task，这里可以
                // 安全地把它交给后备路径（见 mpmc_queue.h 的 enqueue 注释）
                if (!enqueue_global(std::move(task)))  // NOLINT(bugprone-use-after-move)
                {
                    total_rejected_.fetch_add(1, std::memory_order_relaxed);
                    total_submitted_.fetch_add(count, std::memory_order_relaxed);
                    throw QueueFull{};
                }
            }
            ++count;
        }

        total_submitted_.fetch_add(count, std::memory_order_relaxed);
        total_batch_submissions_.fetch_add(1, std::memory_order_relaxed);

        if (auto s = global_queue_.size(); 0 < s && s <= config_.notify_threshold)
        {
            total_notifications_.fetch_add(1, std::memory_order_relaxed);
            event_.notify_one();
        }
    }

    // ========== 生命周期管理 ==========

    /// 优雅关闭：先停时间轮和监控线程，再等待所有已提交任务完成。
    void shutdown();

    /// 立即关闭：丢弃未执行任务，强制停止所有工作线程。
    void shutdown_now();

    /// 查询线程池是否正在运行。
    bool is_running() const noexcept;

    /// 获取运行时统计快照。
    ThreadPoolStats get_stats() const;

    /// 内部接口（供 WorkerThread 使用）
    /// 将任务推入当前工作线程的本地队列；若不在工作线程上下文中则入全局队列。
    /// @param task 待入队任务
    void enqueue_task(Task task);

private:
    /// 创建核心工作线程
    void create_workers();

    /// 将任务入队全局队列（供 submit 模板使用）。
    /// 若队列满则立即触发扩容并带退避重试，超时后返回 false。
    bool enqueue_global(Task task);

    // ---- 弹性扩缩 ----
    void start_monitor();   // 启动监控线程
    void monitor_loop();    // 监控线程主循环：周期性检查负载和空闲
    void try_scale_up();    // 尝试扩容（全局队列利用率 ≥ 75% 时）
    void try_scale_down();  // 尝试缩容（非核心线程空闲超时时）
    void add_worker();      // 创建或复用工作线程

    // ---- Worker 停止辅助 ----
    void stop_all_workers(bool drain);  // 停止所有 worker：设标志 → notify_all → join
    void stop_one_worker(WorkerThread* worker, bool drain);  // 停止单个 worker

    ThreadPoolConfig config_;
    MPMCQueue global_queue_;

    std::vector<std::unique_ptr<WorkerThread>> workers_;  // 工作线程列表（持有所有权）
    std::vector<WorkerThread*> worker_ptrs_;              // 裸指针列表，供窃取查找

    // ---- 时间轮 ----
    TimeWheel time_wheel_;  // 延迟任务调度器（到期回调将任务推入 global_queue_ + notify）

    // ---- 状态 ----
    std::atomic<bool> running_{false};

    // ---- 弹性扩缩 ----
    std::thread monitor_thread_;      // 监控线程
    mutable std::mutex workers_mtx_;  // 保护 workers_/worker_ptrs_ 并发追加与遍历
    std::chrono::steady_clock::time_point last_scale_time_;  // 上次扩缩时间（冷却用）

    // ---- 统计计数器 ----
    // 统计计数器（atomic + relaxed：只需近似值，放松内存序降低同步开销）
    std::atomic<uint64_t> total_submitted_{0};
    std::atomic<uint64_t> total_completed_{0};
    std::atomic<uint64_t> total_rejected_{0};
    std::atomic<uint64_t> steal_success_count_{0};
    std::atomic<uint64_t> steal_fail_count_{0};
    std::atomic<uint64_t> total_batch_submissions_{0};
    std::atomic<uint64_t> total_notifications_{0};

    // next_task_id_ 必须保持原子：生成全局唯一 task id
    std::atomic<uint64_t> next_task_id_{0};

    // ---- 同步原语 ----
    EventCount event_;
};

}  // namespace BThreadPool
