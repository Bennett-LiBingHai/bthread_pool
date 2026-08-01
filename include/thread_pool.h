#pragma once

#include "event_count.h"
#include "task.h"
#include "thread_pool_config.h"
#include "thread_pool_stats.h"
#include "mpmc_queue.h"
#include "work_stealing_queue.h"
#include "worker_thread.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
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

    /// 提交延迟任务（M2 阶段由工作线程检查 is_ready()，M5 接入 TimeWheel）。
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
        auto exec_time = std::chrono::steady_clock::now() + delay;
        Task task(id, std::move(callable), Priority::Normal, exec_time);

        bool enqueued = global_queue_.enqueue(std::move(task));
        if (!enqueued) {
            total_rejected_.fetch_add(1, std::memory_order_relaxed);
            throw std::runtime_error("Task queue is full");
        }

        total_submitted_.fetch_add(1, std::memory_order_relaxed);
        event_.notify_one();
        return future;
    }

    // ========== 生命周期管理 ==========

    /// 优雅关闭：等待所有已提交任务完成后退出。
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
    /// 创建工作线程
    void create_workers();

    ThreadPoolConfig config_;
    MPMCQueue global_queue_;

    std::vector<std::unique_ptr<WorkerThread>> workers_;
    std::vector<WorkerThread*> worker_ptrs_;   // 裸指针列表，供窃取查找

    // ---- 状态 ----
    std::atomic<bool> running_{false};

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
