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
    size_t t = tail_.load(std::memory_order_relaxed);
    // acquire 确保看到 thief 的最新 CAS（head_ 可能已前进）
    size_t h = head_.load(std::memory_order_acquire);
    if (t - h >= capacity_) {
        return false; // 满
    }
    buffer_[t & mask_] = std::move(task);
    // release 确保 task 写入对 thief 的 acquire 可见
    tail_.store(t + 1, std::memory_order_release);
    return true;
}

std::optional<Task> WorkStealingQueue::pop() noexcept {
    size_t t = tail_.load(std::memory_order_relaxed);
    size_t h = head_.load(std::memory_order_acquire);
    //这里窃取线程可能增加head_
    if (t == h) {
        return std::nullopt; // 空
    }
    t = t - 1;
    // release 声明占用该 slot，让 thief 的 acquire 能看到 tail 回退
    tail_.store(t, std::memory_order_release);

    // 再次 acquire 读取 head，确认 thief 没有在我们之前抢走这个 slot。
    // thief 在 h >= t 时直接放弃（不偷最后一个元素），
    // 因此 h == t 是安全的（只有 owner 能取最后一个元素）。
    // 只有 h > t 时说明 thief 已 CAS 超过我们，需要回退。
    if (h <= t) {
        return std::move(buffer_[t & mask_]);
    }
    // h > t：thief 已抢走最后一个元素（或瞬时状态），回退不读 buffer
    // 或者 thief 已经 CAS 超过我们（h > t，瞬时状态）。
    // 无论如何，不读 buffer，直接回退
    tail_.store(t + 1, std::memory_order_release);
    return std::nullopt;
}

// ========== thief 端（窃取线程，CAS 竞争）==========

std::optional<Task> WorkStealingQueue::steal() noexcept {
    size_t h = head_.load(std::memory_order_acquire);
    size_t t = tail_.load(std::memory_order_acquire);
    if (h >= t) {
        return std::nullopt; // 空（或瞬时 head > tail，重试即可）
    }
    Task task = std::move(buffer_[h & mask_]);
    // CAS：多个 thief 竞争同一个 slot，只有第一个成功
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
