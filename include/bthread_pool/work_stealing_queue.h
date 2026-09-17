#pragma once

#include "bthread_pool/task.h"

#include <atomic>
#include <cstddef>
#include <optional>
#include <vector>

namespace BThreadPool
{
/// 本地工作窃取双端队列，Chase-Lev 无锁 SPSC 实现。
///
/// Owner（本地线程）在 tail 端操作：push 尾插、pop 尾出（LIFO）。
/// Thief（窃取线程）在 head 端操作：steal 头出（FIFO，取最旧任务）。
///
/// 为消除 push/steal 绕回竞争（tail_ == head_ + capacity_ 时两者映射同槽，
/// 对多字 value 类型的并发读写会破坏 vtable），判满使用 capacity_ - 1，
/// 确保 tail_ 无法追及 head_ + capacity_，牺牲 1 个槽位换无锁正确性。
///
/// head 和 tail 单调递增，通过 & mask_ 映射到环形 buffer，
/// 容量必须为 2 的幂。
class WorkStealingQueue
{
public:
    /// @param capacity 期望容量，构造时向上取整到 2 的幂
    explicit WorkStealingQueue(size_t capacity);
    ~WorkStealingQueue();

    // 禁止复制和移动（atomic 成员不可复制/移动）
    WorkStealingQueue(const WorkStealingQueue&) = delete;
    WorkStealingQueue& operator=(const WorkStealingQueue&) = delete;
    WorkStealingQueue(WorkStealingQueue&&) = delete;
    WorkStealingQueue& operator=(WorkStealingQueue&&) = delete;

    /// owner 从 tail 端入队，无锁
    /// @return 队列满时返回 false
    bool push(Task task) noexcept;

    /// owner 从 tail 端出队（LIFO），无锁
    /// @return 队列空时返回 nullopt
    std::optional<Task> pop() noexcept;

    /// thief 从 head 端窃取（FIFO），多个 thief 通过 CAS 竞争
    /// @return 队列空或 CAS 失败时返回 nullopt
    std::optional<Task> steal() noexcept;

    /// 近似任务数（瞬时快照，无锁）
    size_t size() const noexcept;

    /// 近似判空（瞬时快照，无锁）
    bool empty() const noexcept;

    /// 近似判满（瞬时快照，无锁），用于 submit 前预检避免 task 被无效移动
    /// 注意：实际容量为 capacity_ - 1（预留 1 槽位防绕回竞争）
    bool full() const noexcept { return size() >= capacity_ - 1; }

private:
    // 缓存行对齐：head_ 被 thief 通过 CAS 写入，
    // tail_ 被 owner 独占写入，避免 false sharing
    alignas(64) std::atomic<size_t> head_{0};
    alignas(64) std::atomic<size_t> tail_{0};

    size_t capacity_;  // buffer 大小 = 2^n，最小 2；有效容量 = capacity_ - 1
    size_t mask_;      // capacity_ - 1，用于 & 运算取模
    std::vector<Task> buffer_;
};

}  // namespace BThreadPool
