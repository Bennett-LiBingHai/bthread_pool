#pragma once

#include "bthread_pool/task.h"

#include <atomic>
#include <cstddef>
#include <optional>
#include <vector>

namespace BThreadPool
{
/// 全局多生产者多消费者无锁队列。
///
/// 基于 Dmitry Vyukov 的 bounded MPMC queue 算法：
/// 每个 slot 带一个单调递增的 sequence 号，同时充当"槽位所有权标记"、
/// "数据就绪标志"和"ABA 防护"三重角色。
///
/// 接口与锁版本完全兼容，调用方无需改动。
class MPMCQueue
{
public:
    /// @param capacity 期望容量，构造时向上取整到 2 的幂
    explicit MPMCQueue(size_t capacity = 1024);
    ~MPMCQueue();

    // 禁止复制和移动
    MPMCQueue(const MPMCQueue&) = delete;
    MPMCQueue& operator=(const MPMCQueue&) = delete;
    MPMCQueue(MPMCQueue&&) = delete;
    MPMCQueue& operator=(MPMCQueue&&) = delete;

    /// 多生产者安全入队
    /// 接受右值引用，入队失败时不消费 task，调用方可安全重试
    /// @return 队列满时返回 false
    bool enqueue(Task&& task) noexcept;

    /// 多消费者安全出队
    /// @return 队列空时返回 nullopt
    std::optional<Task> dequeue() noexcept;

    /// 批量出队（循环调用 dequeue，摊销 CAS 开销）
    std::vector<Task> dequeue_batch(size_t max_count) noexcept;

    /// 近似判空（瞬时快照）
    bool empty() const noexcept;

    /// 近似任务数（瞬时快照）
    size_t size() const noexcept;

private:
    // 每个槽位的结构：sequence 原子 + 任务数据
    // alignas 避免相邻 slot 的 false sharing
    struct alignas(64) Slot
    {
        std::atomic<size_t> sequence{0};
        Task data;

        Slot() = default;

        // 显式移动：atomic 不可复制/移动，需手动搬运值，
        // 使 std::vector::reserve 能通过编译期 is_constructible 检查
        Slot(Slot&& other) noexcept
            : sequence(other.sequence.load(std::memory_order_relaxed))
            , data(std::move(other.data))
        {}

        Slot& operator=(Slot&& other) noexcept
        {
            sequence.store(other.sequence.load(std::memory_order_relaxed),
                           std::memory_order_relaxed);
            data = std::move(other.data);
            return *this;
        }

        Slot(const Slot&) = delete;
        Slot& operator=(const Slot&) = delete;
        ~Slot() = default;
    };

    // 缓存行对齐，head 和 tail 被多线程 CAS 竞争
    alignas(64) std::atomic<size_t> head_{0};
    alignas(64) std::atomic<size_t> tail_{0};

    size_t capacity_;  // buffer 大小，= 2^n
    size_t mask_;      // capacity_ - 1
    std::vector<Slot> buffer_;
};

}  // namespace BThreadPool
