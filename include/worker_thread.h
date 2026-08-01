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

/// 工作线程，每个线程持有本地 WorkStealingQueue，
/// 从本地/全局队列取任务执行，支持工作窃取。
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

    /// 停止工作线程（设置停止标志、唤醒、join）
    void stop();

    /// 将任务推入本地队列头部（供子任务优化使用）
    /// @return 入队成功返回 true，队列满返回 false
    bool push_task(Task task);

    /// 从本地队列尾部窃取任务（供其他工作线程调用）
    /// @return 窃取成功返回任务，队列空返回 nullopt
    std::optional<Task> try_steal();

    /// 获取本地队列当前任务数
    size_t queue_size() const;

    /// 获取上一次执行任务的时间点（用于弹性缩容判断空闲时长）
    std::chrono::steady_clock::time_point last_active_time() const;

    /// 获取当前线程id
    std::thread::id get_thread_id() const;
private:
    /// 主循环：取任务 → 执行 → 重复
    void run_loop();
    /// 等待任务
    void wait_for_work();
    /// 随机从其它线程窃取任务
    std::optional<Task> try_steal_from_random();
    /// 查看是否有任务
    bool has_work() const;
    /// 防止CPU激进地猜测此前的写操作不需要等待
    inline void spin_hint() {
        #if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
            _mm_pause();
        #elif defined(__aarch64__) || defined(_M_ARM64)
            __asm__ volatile("yield");
        #endif
    }

    size_t worker_id_;
    ThreadPoolConfig config_;
    WorkStealingQueue local_queue_;
    std::thread thread_;
    std::atomic<bool> running_{false};

    // ---- 非拥有指针（生命周期由 ThreadPool 保证）----
    MPMCQueue* global_queue_;
    std::vector<WorkerThread*>* peers_;
    std::atomic<uint64_t>* completed_counter_;
    std::atomic<uint64_t>* steal_success_;
    std::atomic<uint64_t>* steal_fail_;
    EventCount* event_;

    // ---- 空闲检测 ----
    std::atomic<std::chrono::steady_clock::rep> last_active_{std::chrono::steady_clock::now().time_since_epoch().count()};

    size_t steal_round_;    //窃取轮转计数器
};
