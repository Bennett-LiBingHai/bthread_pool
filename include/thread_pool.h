#pragma once

#include "event_count.h"
#include "task.h"
#include "thread_pool_config.h"
#include "thread_pool_stats.h"
#include "mpmc_queue.h"
#include "work_stealing_queue.h"
#include "worker_thread.h"
#include "time_wheel.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <vector>

/// 线程池主类，负责任务提交、线程管理、统计收集。
///
/// 使用示例：
/// @code
///   ThreadPoolConfig cfg;
///   ThreadPool pool(cfg);
///   auto fut = pool.submit([](int x) { return x * 2; }, 21);
///   int result = fut.get();  // 42
/// @endcode
class ThreadPool {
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

    /// 提交一个普通任务，返回 std::future 用于获取结果。
    /// @tparam F    可调用对象类型
    /// @tparam Args 参数类型
    /// @param func  可调用对象
    /// @param args  参数
    /// @return future，调用方可阻塞等待结果
    /// @throws std::runtime_error 如果线程池未运行或队列满
    template <typename F, typename... Args>
    [[nodiscard]] auto submit(F&& func, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>>
    {
        using R = std::invoke_result_t<F, Args...>;

        if (!running_.load(std::memory_order_acquire)) {
            throw std::runtime_error("ThreadPool is not running");
        }

        auto promise = std::make_shared<std::promise<R>>();
        auto future = promise->get_future();

        auto callable = [promise = std::move(promise),
                         bound = std::bind(std::forward<F>(func),
                                           std::forward<Args>(args)...)]() mutable {
            try {
                if constexpr (std::is_void_v<R>) {
                    bound();
                    promise->set_value();
                } else {
                    promise->set_value(bound());
                }
            } catch (...) {
                promise->set_exception(std::current_exception());
            }
        };

        uint64_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
        Task task(id, std::move(callable));

        bool enqueued = global_queue_.enqueue(std::move(task));
        if (!enqueued) {
            total_rejected_.fetch_add(1, std::memory_order_relaxed);
            throw std::runtime_error("Task queue is full");
        }

        total_submitted_.fetch_add(1, std::memory_order_relaxed);
        event_.notify_one();
        return future;
    }

    /// 提交带优先级的任务（M2 阶段优先级标记生效，M5 实现三级队列调度）。
    /// @tparam F    可调用对象类型
    /// @tparam Args 参数类型
    /// @param priority 任务优先级
    /// @param func  可调用对象
    /// @param args  参数
    /// @return future
    template <typename F, typename... Args>
    [[nodiscard]] auto submit_with_priority(Priority priority, F&& func, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>>
    {
        using R = std::invoke_result_t<F, Args...>;

        if (!running_.load(std::memory_order_acquire)) {
            throw std::runtime_error("ThreadPool is not running");
        }

        auto promise = std::make_shared<std::promise<R>>();
        auto future = promise->get_future();

        auto callable = [promise = std::move(promise),
                         bound = std::bind(std::forward<F>(func),
                                           std::forward<Args>(args)...)]() mutable {
            try {
                if constexpr (std::is_void_v<R>) {
                    bound();
                    promise->set_value();
                } else {
                    promise->set_value(bound());
                }
            } catch (...) {
                promise->set_exception(std::current_exception());
            }
        };

        uint64_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
        Task task(id, std::move(callable), priority);

        bool enqueued = global_queue_.enqueue(std::move(task));
        if (!enqueued) {
            total_rejected_.fetch_add(1, std::memory_order_relaxed);
            throw std::runtime_error("Task queue is full");
        }

        total_submitted_.fetch_add(1, std::memory_order_relaxed);
        event_.notify_one();
        return future;
    }

    /// 提交延迟任务（M5：通过 TimeWheel 调度，到期后自动入队全局队列）。
    /// 不再使用 Task::exec_time_ + is_ready() 忙等方案。
    /// @tparam F    可调用对象类型
    /// @tparam Args 参数类型
    /// @param delay 延迟时长
    /// @param func  可调用对象
    /// @param args  参数
    /// @return future
    template <typename F, typename... Args>
    [[nodiscard]] auto submit_delayed(std::chrono::milliseconds delay,
                                      F&& func, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>>
    {
        using R = std::invoke_result_t<F, Args...>;

        if (!running_.load(std::memory_order_acquire)) {
            throw std::runtime_error("ThreadPool is not running");
        }

        auto promise = std::make_shared<std::promise<R>>();
        auto future = promise->get_future();

        auto callable = [promise = std::move(promise),
                         bound = std::bind(std::forward<F>(func),
                                           std::forward<Args>(args)...)]() mutable {
            try {
                if constexpr (std::is_void_v<R>) {
                    bound();
                    promise->set_value();
                } else {
                    promise->set_value(bound());
                }
            } catch (...) {
                promise->set_exception(std::current_exception());
            }
        };

        uint64_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
        Task task(id, std::move(callable), Priority::Normal);  // M5: 不携带 exec_time

        total_submitted_.fetch_add(1, std::memory_order_relaxed);
        time_wheel_.add_task(delay, std::move(task));  // M5: 接入时间轮，到期后回调入队
        return future;
    }

    // ========== 生命周期管理 ==========

    /// 优雅关闭：先停时间轮和监控线程，再等待所有已提交任务完成。
    void shutdown();

    /// 立即关闭：丢弃未执行任务，强制停止所有工作线程。
    void shutdown_now();

    /// 查询线程池是否正在运行。
    bool is_running() const noexcept;

    // ========== 统计信息 ==========

    /// 获取运行时统计快照。
    ThreadPoolStats get_stats() const;

    // ========== 内部接口（供 WorkerThread 使用）==========

    /// 将任务推入当前工作线程的本地队列；若不在工作线程上下文中则入全局队列。
    /// @param task 待入队任务
    void enqueue_task(Task task);

    /// 尝试获取当前执行线程对应的工作线程索引。
    /// @return 如果当前线程是工作线程则返回其索引，否则返回 nullopt
    std::optional<size_t> current_worker_index() const;

private:
    /// 创建核心工作线程
    void create_workers();

    // ---- M5: 弹性扩缩 ----
    void start_monitor();       // 启动监控线程
    void monitor_loop();        // 监控线程主循环：周期性检查负载和空闲
    void try_scale_up();        // 尝试扩容（全局队列利用率高时）
    void try_scale_down();      // 尝试缩容（非核心线程空闲超时时）
    void add_worker();          // 创建并启动一个新工作线程

    ThreadPoolConfig config_;
    MPMCQueue global_queue_;

    std::vector<std::unique_ptr<WorkerThread>> workers_;    // 工作线程列表（持有所有权）
    std::vector<WorkerThread*> worker_ptrs_;                 // 裸指针列表，供窃取查找

    // ---- M5: 时间轮 ----
    TimeWheel time_wheel_;  // 延迟任务调度器（到期回调将任务推入 global_queue_ + notify）

    // ---- 状态 ----
    std::atomic<bool> running_{false};

    // ---- M5: 弹性扩缩 ----
    std::thread monitor_thread_;                  // 监控线程
    mutable std::mutex workers_mtx_;              // 保护 workers_/worker_ptrs_ 并发追加与遍历
    std::chrono::steady_clock::time_point last_scale_time_{};  // 上次扩缩时间（冷却用）

    // ---- 统计计数器 ----
    std::atomic<uint64_t> total_submitted_{0};
    std::atomic<uint64_t> total_completed_{0};
    std::atomic<uint64_t> total_rejected_{0};
    std::atomic<uint64_t> steal_success_count_{0};
    std::atomic<uint64_t> steal_fail_count_{0};
    std::atomic<uint64_t> next_task_id_{0};

    // ---- 同步原语 ----
    EventCount event_;
};
