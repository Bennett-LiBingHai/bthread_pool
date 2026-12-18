#include "bthread_pool/work_stealing_queue.h"

#include <cstddef>

namespace BThreadPool
{
WorkStealingQueue::WorkStealingQueue(size_t capacity)
{
    // 向上取整到 2 的幂，最小 2（容量为 1 时无法避免 push/steal 绕回竞争）
    capacity_ = 1;
    while (capacity_ < capacity)
    {
        capacity_ <<= 1;
    }
    if (capacity_ < 2)
        capacity_ = 2;
    // 判满使用 capacity_ - 1，确保 tail_ 永远达不到 head_ + capacity_，
    // 从而 push 和 steal 不会映射到同一物理槽位，消除 vtable 并发破坏。
    mask_ = capacity_ - 1;
    buffer_.resize(capacity_);
}

WorkStealingQueue::~WorkStealingQueue() = default;

// ========== owner 端（本地线程独占）==========

bool WorkStealingQueue::push(Task task) noexcept
{
    //1.读取当前 tail_ 和 head_，检查缓冲区是否已满
    size_t t = tail_.load(std::memory_order_relaxed);
    // acquire 确保看到 thief 的最新 CAS（head_ 可能已前进）
    size_t h = head_.load(std::memory_order_acquire);
    // 判满阈值 capacity_ - 1：防止 tail_ == head_ + capacity_ 时 push 和 steal
    // 映射到同一物理槽位，导致 owner destroy() 与 thief move_to() 并发破坏 vtable。
    // 用有符号差值判满：模 2^64 的减法在计数器回绕后仍正确，
    // 差值恒被容量约束，转成 ptrdiff_t 不会被误判。
    if (static_cast<ptrdiff_t>(t - h) >= static_cast<ptrdiff_t>(capacity_ - 1))
    {
        return false;  // 满
    }
    //2.将元素写入缓冲区 tail_ 对应的下标位置
    buffer_[t & mask_] = std::move(task);
    //3.原子递增 tail_
    // release 确保 task 写入对 thief 的 acquire 可见
    tail_.store(t + 1, std::memory_order_release);
    return true;
}

std::optional<Task> WorkStealingQueue::pop() noexcept
{
    //快速判空
    size_t t = tail_.load(std::memory_order_relaxed);
    size_t h = head_.load(std::memory_order_acquire);
    if (t == h)
    {
        return std::nullopt;
    }
    //1.原子递减 tail_，预先预留一个元素位置
    t = t - 1;
    // release：声明占用该 slot，thief 的 acquire 能看到 tail 回退
    tail_.store(t, std::memory_order_release);

    //2.读取当前 head_ 值，用有符号差值判断剩余元素数（回绕安全，
    //   且能正确表示 thief 推进 head 导致的瞬时负数）
    h = head_.load(std::memory_order_acquire);
    ptrdiff_t remaining = static_cast<ptrdiff_t>(t - h);
    //2.1.若剩余元素数大于 1，直接返回 tail_ 位置的元素，无竞争
    if (remaining > 0)
    {
        return std::move(buffer_[t & mask_]);
    }
    //2.2.若剩余元素数为 0：队列仅剩最后一个元素，需与窃取线程 CAS 竞争
    if (remaining == 0)
    {
        if (head_.compare_exchange_strong(h, h + 1, std::memory_order_acq_rel,
                                          std::memory_order_relaxed))
        {
            // acquire fence 防止编译器将非原子的 buffer_ 读重排到 CAS 之前。
            // CAS 成功后才拥有槽位所有权，buffer 读必须发生在 CAS 之后。
            std::atomic_thread_fence(std::memory_order_acquire);
            Task task = std::move(buffer_[t & mask_]);
            tail_.store(h + 1, std::memory_order_release);
            return task;
        }
        // CAS 失败：恢复 tail 为原值 t+1，不能用 h+1（head 已被 thief 推进，
        // 用 h+1 会导致 tail 超前，留下空槽位）。
        tail_.store(t + 1, std::memory_order_release);
        return std::nullopt;
    }

    //2.3.若剩余元素数为负：队列为空（或瞬时 head > tail），恢复 tail_ 原值并返回空
    tail_.store(t + 1, std::memory_order_release);
    return std::nullopt;
}

// ========== thief 端（窃取线程，CAS 竞争）==========

std::optional<Task> WorkStealingQueue::steal() noexcept
{
    //1.读取当前 head_，tail_，若剩余元素数 <= 0：队列为空，返回空
    size_t h = head_.load(std::memory_order_acquire);
    size_t t = tail_.load(std::memory_order_acquire);
    if (static_cast<ptrdiff_t>(t - h) <= 0)
    {
        return std::nullopt;  // 空（或瞬时 head > tail，重试即可）
    }
    // 关键：先 CAS 抢占 slot，成功后再读 buffer。
    // 用 acq_rel + acquire fence 确保非原子 buffer_ 读不会重排到 CAS 之前。
    if (head_.compare_exchange_strong(h, h + 1, std::memory_order_acq_rel,
                                      std::memory_order_relaxed))
    {
        // acquire fence 防止编译器将非原子的 buffer_ 读重排到 CAS 之前
        std::atomic_thread_fence(std::memory_order_acquire);
        return std::move(buffer_[h & mask_]);
    }
    return std::nullopt;
}

// ========== 近似查询（无锁瞬时快照）==========

size_t WorkStealingQueue::size() const noexcept
{
    size_t t = tail_.load(std::memory_order_relaxed);
    size_t h = head_.load(std::memory_order_relaxed);
    // 模 2^64 的有符号差值：即使 head/tail 回绕，差值仍然正确
    ptrdiff_t d = static_cast<ptrdiff_t>(t - h);
    return d > 0 ? static_cast<size_t>(d) : 0;
}

bool WorkStealingQueue::empty() const noexcept
{
    return size() == 0;
}

}  // namespace BThreadPool
