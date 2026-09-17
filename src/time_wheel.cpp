#include "bthread_pool/time_wheel.h"
#include <pthread.h>

namespace BThreadPool
{
TimeWheel::TimeWheel(size_t slot_count, size_t tick_ms, TaskSink sink)
    : slot_count_{slot_count}
    , tick_ms_{tick_ms}
    , sink_{std::move(sink)}
{
    // 预分配所有槽位（空链表）
    slots_.resize(slot_count_);
}

TimeWheel::~TimeWheel()
{
    stop();
}

void TimeWheel::start()
{
    running_.store(true, std::memory_order_release);
    tick_thread_ = std::thread(&TimeWheel::tick_loop, this);
}

void TimeWheel::stop()
{
    {
        std::lock_guard<std::mutex> lock(mtx_);
        running_.store(false, std::memory_order_release);
    }
    cv_.notify_all();
    if (tick_thread_.joinable())
    {
        tick_thread_.join();
    }

    // tick 线程已退出，flush 所有剩余槽位（即使未到期）
    {
        std::lock_guard<std::mutex> lock(mtx_);
        for (size_t i = 0; i < slot_count_; ++i)
        {
            size_t slot = (current_slot_ + i) % slot_count_;
            for (auto& task : slots_[slot])
            {
                sink_(std::move(task));
            }
            slots_[slot].clear();
        }
    }
}

void TimeWheel::stop_now()
{
    {
        std::lock_guard<std::mutex> lock(mtx_);
        running_.store(false, std::memory_order_release);
    }
    cv_.notify_all();
    if (tick_thread_.joinable())
    {
        tick_thread_.join();
    }
    // 不 flush：未到期任务直接被丢弃
}

void TimeWheel::add_task(std::chrono::milliseconds delay, Task task)
{
    std::lock_guard<std::mutex> lock(mtx_);
    size_t ticks = static_cast<size_t>(delay.count()) / tick_ms_;
    if (ticks == 0)
        ticks = 1;  // 至少延迟 1 个 tick，避免立即入当前槽
    size_t slot = (current_slot_ + ticks) % slot_count_;
    slots_[slot].push_back(std::move(task));
}

void TimeWheel::tick_loop()
{
    pthread_setname_np(pthread_self(), "tp_tw");
    while (running_.load(std::memory_order_acquire))
    {
        std::unique_lock<std::mutex> lock(mtx_);
        // 等待一个 tick 间隔或被 stop() 唤醒
        cv_.wait_for(lock, std::chrono::milliseconds(tick_ms_),
                     [this] { return !running_.load(std::memory_order_acquire); });

        if (!running_.load(std::memory_order_acquire))
            break;

        // splice: O(1) 将当前槽位的整个链表移出
        std::list<Task> ready;
        ready.splice(ready.end(), slots_[current_slot_]);
        current_slot_ = (current_slot_ + 1) % slot_count_;
        lock.unlock();

        // 不持锁，将到期任务推入目标队列
        for (auto& task : ready)
        {
            sink_(std::move(task));
        }
    }
}

}  // namespace BThreadPool
