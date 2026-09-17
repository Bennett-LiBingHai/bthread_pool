#include "mpmc_queue.h"

MPMCQueue::MPMCQueue(size_t capacity)
{
    // 向上取整到 2 的幂
    capacity_ = 1;
    while (capacity_ < capacity)
    {
        capacity_ <<= 1;
    }
    mask_ = capacity_ - 1;
    // reserve + emplace_back：避免 resize() 对不可复制/移动元素的编译问题
    buffer_.reserve(capacity_);
    for (size_t i = 0; i < capacity_; ++i)
    {
        buffer_.emplace_back();  // sequence 默认初始化为 0，data 默认构造
        buffer_[i].sequence.store(i, std::memory_order_relaxed);
    }
}

MPMCQueue::~MPMCQueue() = default;

// ========== 入队（多生产者）==========

bool MPMCQueue::enqueue(Task&& task) noexcept
{
    size_t pos = tail_.load(std::memory_order_relaxed);
    for (;;)
    {
        auto& slot = buffer_[pos & mask_];
        size_t seq = slot.sequence.load(std::memory_order_acquire);

        if (seq == pos)
        {
            // 槽位空闲，尝试 CAS 声明所有权
            // relaxed：只是计数器推进，数据同步靠 sequence 的 release/acquire
            if (tail_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed,
                                            std::memory_order_relaxed))
            {
                // 声明成功，写入数据后通过 sequence 发布给消费者
                slot.data = std::move(task);
                slot.sequence.store(pos + 1, std::memory_order_release);
                return true;
            }
            // CAS 失败（被其他生产者抢先），pos 已被 CAS_weak 更新为最新 tail
            // 继续循环重试
        }
        else if (seq < pos)
        {
            // sequence 落后于当前 tail，说明对应槽位尚未被消费者释放
            // → 队列满
            return false;
        }
        else
        {
            // seq > pos：其他生产者已声明但尚未写入 sequence
            // 重新加载 tail 并重试
            pos = tail_.load(std::memory_order_relaxed);
        }
    }
}

// ========== 出队（多消费者）==========

std::optional<Task> MPMCQueue::dequeue() noexcept
{
    size_t pos = head_.load(std::memory_order_relaxed);
    for (;;)
    {
        auto& slot = buffer_[pos & mask_];
        size_t seq = slot.sequence.load(std::memory_order_acquire);

        if (seq == pos + 1)
        {
            // 槽位已有数据就绪，尝试 CAS 声明所有权
            if (head_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed,
                                            std::memory_order_relaxed))
            {
                // 声明成功，读取数据后释放槽位
                Task task = std::move(slot.data);
                // pos + capacity_：将这个槽位的 sequence 推进到下一次绕回时的
                // 预期值，天然防 ABA
                slot.sequence.store(pos + capacity_, std::memory_order_release);
                return task;
            }
            // CAS 失败（被其他消费者抢先），pos 已更新，重试
        }
        else if (seq <= pos)
        {
            // 槽位尚未被生产者填充 → 队列空
            return std::nullopt;
        }
        else
        {
            // seq > pos + 1：其他消费者已声明但尚未更新 sequence
            // 重新加载 head 并重试
            pos = head_.load(std::memory_order_relaxed);
        }
    }
}

// ========== 批量出队（单次 CAS）==========

/// 批量出队：用一次 CAS 抢占 head_ 的一段区间，每 slot 等待生产者就绪后收集。
/// 把 N 次 CAS 降为 1 次，大幅减少多消费者时 head_ 的争用。
std::vector<Task> MPMCQueue::dequeue_batch(size_t max_count)
{
    if (max_count == 0)
        return {};

    size_t pos = head_.load(std::memory_order_relaxed);

    for (;;)
    {
        size_t tail_snap = tail_.load(std::memory_order_acquire);
        size_t available = (tail_snap > pos) ? (tail_snap - pos) : 0;
        if (available == 0)
            return {};

        size_t count = std::min(max_count, available);

        // 单次 CAS 抢占 [pos, pos+count)
        // 成功时 pos 不被修改（保持原 head 值），失败时 pos 更新为当前 head 并重试
        if (head_.compare_exchange_weak(pos, pos + count, std::memory_order_acq_rel,
                                        std::memory_order_relaxed))
        {
            std::vector<Task> batch;
            batch.reserve(count);

            for (size_t i = 0; i < count; ++i)
            {
                size_t idx = pos + i;
                auto& slot = buffer_[idx & mask_];

                // 等待生产者完成写入（tail CAS 成功但 sequence 尚未更新）
                while (slot.sequence.load(std::memory_order_acquire) != idx + 1)
                {
// 窗口极短，自旋等待即可
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
                    __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(_M_ARM64)
                    __asm__ volatile("yield");
#endif
                }

                batch.push_back(std::move(slot.data));
                slot.sequence.store(idx + capacity_, std::memory_order_release);
            }

            return batch;
        }
        // CAS 失败：pos 已被 compare_exchange_weak 更新为当前 head_，循环重试
    }
}

// ========== 近似查询 ==========

bool MPMCQueue::empty() const noexcept
{
    return size() == 0;
}

size_t MPMCQueue::size() const noexcept
{
    int64_t diff = static_cast<int64_t>(tail_.load(std::memory_order_relaxed)) -
                   static_cast<int64_t>(head_.load(std::memory_order_relaxed));
    return diff < 0 ? 0 : static_cast<size_t>(diff);
}
