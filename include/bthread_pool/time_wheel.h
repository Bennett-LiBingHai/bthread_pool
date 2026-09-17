#pragma once

#include "bthread_pool/task.h"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <list>
#include <mutex>
#include <thread>
#include <vector>

namespace BThreadPool
{
/// 单层级时间轮，用于延迟任务调度。
/// 非单例：每个 ThreadPool 实例持有独立的 TimeWheel。
///
/// 到期任务通过回调推入全局队列，tick 线程不直接执行任务，
/// 避免持锁执行导致死锁或延迟放大。
class TimeWheel
{
public:
    /// 到期任务回调类型：由调用方决定如何入队
    using TaskSink = std::function<void(Task)>;

    /// @param slot_count  槽位数
    /// @param tick_ms     每个 tick 的毫秒数（时间轮精度）
    /// @param sink        到期任务回调
    TimeWheel(size_t slot_count, size_t tick_ms, TaskSink sink);
    ~TimeWheel();

    // 禁止复制和移动
    TimeWheel(const TimeWheel&) = delete;
    TimeWheel& operator=(const TimeWheel&) = delete;
    TimeWheel(TimeWheel&&) = delete;
    TimeWheel& operator=(TimeWheel&&) = delete;

    /// 启动 tick 线程
    void start();

    /// 优雅停止：flush 所有剩余槽位中的任务（即使未到期），再 join
    void stop();

    /// 立即停止：丢弃未到期任务，直接 join
    void stop_now();

    /// 添加延迟任务（线程安全）
    /// @param delay  延迟时长（相对当前时刻）
    /// @param task   待调度任务
    void add_task(std::chrono::milliseconds delay, Task task);

private:
    /// tick 线程主循环：周期性地将当前槽位任务推入 sink
    void tick_loop();

    size_t slot_count_;
    size_t tick_ms_;
    size_t current_slot_{0};
    std::vector<std::list<Task>> slots_;  // 每个槽位是 Task 链表
    TaskSink sink_;                       // 到期回调
    std::thread tick_thread_;
    std::atomic<bool> running_{false};
    std::mutex mtx_;
    std::condition_variable cv_;
};

}  // namespace BThreadPool
