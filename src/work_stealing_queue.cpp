#include "work_stealing_queue.h"

WorkStealingQueue::WorkStealingQueue(size_t capacity) {
    // 向上取整到 2 的幂
    capacity_ = 1;
    while (capacity_ < capacity) {
        capacity_ <<= 1;
    }
    mask_ = capacity_ - 1;
    buffer_.resize(capacity_);
}

WorkStealingQueue::~WorkStealingQueue() = default;

// ========== owner 端（本地线程独占）==========

bool WorkStealingQueue::push(Task task) noexcept {
    //1.读取当前 tail_ 和 head_，检查缓冲区是否已满
    size_t t = tail_.load(std::memory_order_relaxed);
    // acquire 确保看到 thief 的最新 CAS（head_ 可能已前进）
    size_t h = head_.load(std::memory_order_acquire);
    if (t - h >= capacity_) {
        return false; // 满
    }
    //2.将元素写入缓冲区 tail_ 对应的下标位置
    buffer_[t & mask_] = std::move(task);
    //3.原子递增 tail_
    // release 确保 task 写入对 thief 的 acquire 可见
    tail_.store(t + 1, std::memory_order_release);
    return true;
}

std::optional<Task> WorkStealingQueue::pop() noexcept {
    //快速判空
    size_t t = tail_.load(std::memory_order_relaxed);
    size_t h = head_.load(std::memory_order_acquire);
    if (t == h) {
        return std::nullopt;
    }
    //1.原子递减 tail_，预先预留一个元素位置
    t = t - 1;
    // release：声明占用该 slot，thief 的 acquire 能看到 tail 回退
    tail_.store(t, std::memory_order_release);

    //2.读取当前 head_ 值，分三种情况处理
    h = head_.load(std::memory_order_acquire);
    //2.1.若 tail_ > head_：队列元素数量大于 1，直接返回 tail_ 位置的元素，无竞争
    if (h < t) {
        return std::move(buffer_[t & mask_]);
    }
    //2.2.若 tail_ == head_：队列仅剩最后一个元素，需与窃取线程竞争
    if (h == t) {
        Task task = std::move(buffer_[t & mask_]);
        if (head_.compare_exchange_strong(h, h + 1,
                std::memory_order_release, std::memory_order_relaxed)) {
            // CAS 成功：owner 赢得了最后一个元素
            tail_.store(h + 1, std::memory_order_release);
            return task;
        }
        // CAS 失败：thief 抢先拿走了，回退 tail
        tail_.store(h + 1, std::memory_order_release);
        return std::nullopt;
    }

    //2.3.若 tail_ < head_：队列为空，恢复 tail_ 原值并返回空
    tail_.store(t + 1, std::memory_order_release);
    return std::nullopt;
}

// ========== thief 端（窃取线程，CAS 竞争）==========

std::optional<Task> WorkStealingQueue::steal() noexcept {
    //1.读取当前 head_，tail_，若 head_ >= tail_：队列为空，返回空
    size_t h = head_.load(std::memory_order_acquire);
    size_t t = tail_.load(std::memory_order_acquire);
    if (h >= t) {
        return std::nullopt; // 空（或瞬时 head > tail，重试即可）
    }
    //2.读取 head_ 位置对应的元素
    Task task = std::move(buffer_[h & mask_]);
    //3.用 CAS 尝试将 head_ 从旧值递增 1
    // release 确保 buffer 读取完成后再发布给 owner
    if (head_.compare_exchange_strong(h, h + 1,
            std::memory_order_release, std::memory_order_relaxed)) {
        return task; // 窃取成功
    }
    return std::nullopt; // 被别的 thief 抢先
}

// ========== 近似查询（无锁瞬时快照）==========

size_t WorkStealingQueue::size() const noexcept {
    int64_t diff = static_cast<int64_t>(tail_.load(std::memory_order_relaxed))
                 - static_cast<int64_t>(head_.load(std::memory_order_relaxed));
    return diff < 0 ? 0 : static_cast<size_t>(diff);
}

bool WorkStealingQueue::empty() const noexcept {
    return size() == 0;
}
