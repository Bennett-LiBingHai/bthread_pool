#pragma once

#include "task.h"
#include "thread_pool_config.h"
#include "mpmc_queue.h"
#include "work_stealing_queue.h"

#include <atomic>
#include <optional>
#include <thread>
#include <vector>

class EventCount;

#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
  #include <emmintrin.h>
#endif

/// 工作线程，每个线程持有三个优先级 WorkStealingQueue（高/普通/低），
/// 从本地/全局队列取任务执行，支持按优先级工作窃取。
class WorkerThread {
public:
    /// 构造函数
    /// @param worker_id    线程编号
    /// @param config       线程池配置引用
    /// @param global_queue 全局 MPMC 队列指针（非拥有）
    /// @param peers        所有工作线程指针列表（非拥有，用于窃取）
    /// @param completed_counter 已完成任务计数器（非拥有）
    /// @param steal_success     窃取成功计数器（非拥有）
    /// @param steal_fail        窃取失败计数器（非拥有）
    /// @param event            线程池事件计数器（非拥有，用于等待/唤醒）
    WorkerThread(size_t worker_id,
                 const ThreadPoolConfig& config,
                 MPMCQueue* global_queue,
                 std::vector<WorkerThread*>* peers,
                 std::atomic<uint64_t>* completed_counter,
                 std::atomic<uint64_t>* steal_success,
                 std::atomic<uint64_t>* steal_fail,
                 EventCount* event);

    ~WorkerThread();

    // 禁止复制和移动
    WorkerThread(const WorkerThread&) = delete;
    WorkerThread& operator=(const WorkerThread&) = delete;
    WorkerThread(WorkerThread&&) = delete;
    WorkerThread& operator=(WorkerThread&&) = delete;

    /// 启动工作线程（创建 std::thread 并开始 run_loop）
    void start();

    /// 优雅停止：drain 本地队列中的剩余任务，再 join
    void stop();

    /// 立即停止：丢弃本地队列中的任务，直接 join
    void stop_now();

    /// 请求停止（仅设置标志，不 join 不 drain，供弹性缩容用）
    void request_stop();

    /// 裸 join（不设置任何标志，假设调用方已设好 drain_on_exit_ 和 running_）
    void join();

    /// 将任务推入对应优先级的本地队列（供子任务优化使用）
    /// 满时返回 false 且不消费 task，调用方可回退到全局队列
    /// @return 入队成功返回 true，队列满返回 false
    bool push_task(Task& task);

    /// 从本地队列窃取任务（供其他工作线程调用）
    /// 按高→普通→低优先级尝试
    /// @return 窃取成功返回任务，队列空返回 nullopt
    std::optional<Task> try_steal();

    /// 获取本地三个队列的任务总数
    size_t queue_size() const;

    /// 获取上一次执行任务的时间点（用于弹性缩容判断空闲时长）
    std::chrono::steady_clock::time_point last_active_time() const;

    /// 空闲时长（正在执行中返回 0）
    std::chrono::milliseconds idle_duration() const;

    /// 是否正在执行任务
    bool is_executing() const noexcept;

    /// 获取当前线程id
    std::thread::id get_thread_id() const;

    /// 查询工作线程是否在运行（M5 弹性缩容用）
    bool is_running() const noexcept { return running_.load(std::memory_order_acquire); }

    /// 设置 drain_on_exit 标志（M5：供 ThreadPool::shutdown 在设 running_=false 前调用）
    void set_drain_on_exit() { drain_on_exit_.store(true, std::memory_order_release); }

    /// 获取当前线程对应的 WorkerThread 指针（通过 thread_local 实现 O(1) 无锁查找）
    /// @return 若当前线程是工作线程则返回其指针，否则返回 nullptr
    static WorkerThread* current_worker() { return tls_current_worker_; }

private:
    /// 主循环：取任务 → 执行 → 重复
    void run_loop();

    /// 按优先级取任务（核心调度逻辑）
    std::optional<Task> fetch_task();

    /// 将批量任务按优先级分发到三个本地队列
    void distribute_batch(std::vector<Task> batch);

    /// 从任意本地队列弹出一个任务
    std::optional<Task> pop_any_local();

    /// 按优先级从其他线程窃取（高→普通→低，跨所有 peer）
    std::optional<Task> steal_by_priority();

    /// 从单个 peer 窃取：按高→普通→低尝试（仅供 steal_by_priority 调用）
    std::optional<Task> try_steal_high();     // 偷高优队列
    std::optional<Task> try_steal_normal();   // 偷普通队列
    std::optional<Task> try_steal_low();      // 偷低优队列

    /// 等待任务
    void wait_for_work();

    /// 查看是否有任务（三个本地队列 + 全局队列）
    bool has_work() const;

    /// 防止CPU激进地猜测此前的写操作不需要等待
    inline void spin_hint() {
        #if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
            _mm_pause();
        #elif defined(__aarch64__) || defined(_M_ARM64)
            __asm__ volatile("yield");
        #endif
    }

    size_t worker_id_;              // 线程编号
    ThreadPoolConfig config_;       // 线程池配置副本

    // ---- 三级优先级本地队列 ----
    WorkStealingQueue high_queue_;    // 高优先级本地队列
    WorkStealingQueue normal_queue_;  // 普通优先级本地队列
    WorkStealingQueue low_queue_;     // 低优先级本地队列

    // ---- 防饥饿 ----
    // 两个独立计数器：普通被高优饿死，低优被高优+普通共同饿死
    uint32_t starvation_counter_{0};                     // 高优执行计数→保护普通
    uint32_t low_starvation_counter_{0};                 // 高优+普通执行计数→保护低优
    static constexpr uint32_t STARVATION_INTERVAL = 10;      // 每 N 次高优后强制检查普通
    static constexpr uint32_t LOW_STARVATION_INTERVAL = 15;  // 每 M 次高优/普通后强制检查低优

    std::thread thread_;              // 底层 std::thread 对象
    std::atomic<bool> running_{false}; // 运行标志
    std::atomic<bool> drain_on_exit_{false}; // 退出时是否 drain 本地队列（M5 优雅停止用）

    // ---- 非拥有指针（生命周期由 ThreadPool 保证）----
    MPMCQueue* global_queue_;               // 全局 MPMC 队列指针
    std::vector<WorkerThread*>* peers_;     // 所有工作线程裸指针列表（用于窃取）
    std::atomic<uint64_t>* completed_counter_; // 已完成任务计数
    std::atomic<uint64_t>* steal_success_;     // 窃取成功计数
    std::atomic<uint64_t>* steal_fail_;        // 窃取失败计数
    EventCount* event_;                        // 事件计数器（等待/唤醒）

    // ---- 空闲检测 ----
    std::atomic<std::chrono::steady_clock::rep> last_active_{
        std::chrono::steady_clock::now().time_since_epoch().count()}; // 最后活跃时间戳
    std::atomic<bool> is_executing_{false}; // 是否正在执行任务

    size_t steal_round_;  // 窃取轮转计数器（round-robin 起点）

    static thread_local WorkerThread* tls_current_worker_;  // 当前线程对应的 worker（无锁查找）
};
