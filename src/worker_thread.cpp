#include "bthread_pool/worker_thread.h"
#include "bthread_pool/event_count.h"
#include <pthread.h>
#include <string>

namespace BThreadPool
{
thread_local WorkerThread* WorkerThread::tls_current_worker_ = nullptr;

WorkerThread::WorkerThread(size_t worker_id, const ThreadPoolConfig& config,
                           MPMCQueue* global_queue, std::vector<WorkerThread*>* peers,
                           std::atomic<uint64_t>* completed_counter,
                           std::atomic<uint64_t>* steal_success, std::atomic<uint64_t>* steal_fail,
                           EventCount* event)
    : worker_id_{worker_id}
    , config_{config}
    , global_queue_{global_queue}
    , peers_{peers}
    , completed_counter_{completed_counter}
    , steal_success_{steal_success}
    , steal_fail_{steal_fail}
    , event_{event}
    , high_queue_{config.local_queue_capacity}
    , normal_queue_{config.local_queue_capacity}
    , low_queue_{config.local_queue_capacity}
    , steal_round_{worker_id_}
{}

WorkerThread::~WorkerThread()
{
    stop();
}

// ========== 生命周期 ==========

/// 启动工作线程（创建 std::thread 并开始 run_loop）
void WorkerThread::start()
{
    running_ = true;
    thread_ = std::thread{&WorkerThread::run_loop, this};
}

/// 优雅停止：设 drain 标志 → 设停止标志 → join
/// run_loop 退出循环后会 drain 本地队列中的剩余任务。
/// 注意：notify_all 由 ThreadPool::shutdown/shutdown_now 统一调用
void WorkerThread::stop()
{
    drain_on_exit_.store(true, std::memory_order_release);
    running_.store(false, std::memory_order_release);
    if (thread_.joinable())
    {
        thread_.join();
    }
}

/// 立即停止：不 drain 本地队列，设停止标志 → join
void WorkerThread::stop_now()
{
    running_.store(false, std::memory_order_release);
    if (thread_.joinable())
    {
        thread_.join();
    }
}

/// 请求停止（仅设置标志，不 join 不 drain，供弹性缩容用）
void WorkerThread::request_stop()
{
    running_.store(false, std::memory_order_release);
}

/// 裸 join（不设置任何标志，假设调用方已设好 drain_on_exit_ 和 running_）。
/// 注意：调用方负责在 join 前通过 event_.notify_all() 唤醒可能阻塞的线程。
void WorkerThread::join()
{
    if (thread_.joinable())
    {
        thread_.join();
    }
}

// ========== 主循环 ==========

/// 主循环：取任务 → 执行 → 重复
void WorkerThread::run_loop()
{
    tls_current_worker_ = this;
    std::string name = "tp_w" + std::to_string(worker_id_);
    pthread_setname_np(pthread_self(), name.c_str());

    while (running_.load(std::memory_order_acquire))
    {
        auto task = fetch_task();
        if (task.has_value())
        {
            is_executing_.store(true, std::memory_order_release);
            (*task)();
            completed_counter_->fetch_add(1, std::memory_order_relaxed);
            last_active_.store(std::chrono::steady_clock::now().time_since_epoch().count(),
                               std::memory_order_release);
            is_executing_.store(false, std::memory_order_release);
        }
        else
        {
            wait_for_work();
        }
    }

    // 优雅停止：drain 本地队列 + 全局队列中的剩余任务
    if (drain_on_exit_.load(std::memory_order_acquire))
    {
        while (true)
        {
            auto task = pop_any_local();
            if (!task.has_value())
            {
                task = global_queue_->dequeue();
            }
            if (!task.has_value())
                break;
            (*task)();
            completed_counter_->fetch_add(1, std::memory_order_relaxed);
        }
    }

    tls_current_worker_ = nullptr;
}

// ========== 核心调度：按优先级取任务 ==========

/// 按优先级取任务（核心调度逻辑）
std::optional<Task> WorkerThread::fetch_task()
{
    // 1. 普通饥饿防护：每 STARVATION_INTERVAL 次高优后，强制检查普通
    //    防止高优任务持续涌入时普通任务无限等待
    if (starvation_counter_ >= STARVATION_INTERVAL)
    {
        auto task = normal_queue_.pop();
        if (task.has_value())
        {
            starvation_counter_ = 0;
            return task;
        }
    }

    // 2. 低优饥饿防护：每 LOW_STARVATION_INTERVAL 次高优+普通后，强制检查低优
    //    防止高优+普通任务共同饿死低优
    if (low_starvation_counter_ >= LOW_STARVATION_INTERVAL)
    {
        auto task = low_queue_.pop();
        if (task.has_value())
        {
            low_starvation_counter_ = 0;
            return task;
        }
    }

    // 3. 高优队列
    auto task = high_queue_.pop();
    if (task.has_value())
    {
        starvation_counter_++;      // 高优记入普通饥饿
        low_starvation_counter_++;  // 高优记入低优饥饿
        return task;
    }

    // 4. 普通队列
    task = normal_queue_.pop();
    if (task.has_value())
    {
        low_starvation_counter_++;  // 普通记入低优饥饿
        return task;
    }

    // 5. 低优队列（正常路径）
    task = low_queue_.pop();
    if (task.has_value())
        return task;

    // 6. 全局队列批量拉取，按优先级分发
    auto batch = global_queue_->dequeue_batch(config_.batch_size);
    if (!batch.empty())
    {
        distribute_batch(std::move(batch));
        return pop_any_local();
    }

    // 7. 按优先级窃取
    if (config_.enable_work_stealing)
    {
        return steal_by_priority();
    }

    return std::nullopt;
}

// ========== 批量分发 ==========

/// 将批量任务按优先级分发到三个本地队列。
void WorkerThread::distribute_batch(std::vector<Task> batch)
{
    auto queue_for = [this](Priority p) -> WorkStealingQueue& {
        switch (p)
        {
        case Priority::High:
            return high_queue_;
        case Priority::Normal:
            return normal_queue_;
        case Priority::Low:
            return low_queue_;
        }
        return low_queue_;  // unreachable
    };

    for (auto& t : batch)
    {
        auto& q = queue_for(t.get_priority());
        if (!q.full())
        {
            q.push(std::move(t));
        }
        else
        {
            global_queue_->enqueue(std::move(t));
        }
    }
}

/// 从任意本地队列弹出一个任务
std::optional<Task> WorkerThread::pop_any_local()
{
    auto t = high_queue_.pop();
    if (t)
        return t;
    t = normal_queue_.pop();
    if (t)
        return t;
    return low_queue_.pop();
}

// ========== 优先级窃取 ==========

/// 按优先级从其他线程窃取（高→普通→低，每轮最多检查 steal_max_peers 个 peer）
/// 利用时间局部性：从上次成功的 peer 之后继续，减少无效 CAS。
std::optional<Task> WorkerThread::steal_by_priority()
{
    const size_t n = peers_->size();
    if (n <= 1)
        return std::nullopt;

    size_t max_check = std::min(n, config_.steal_max_peers);
    const size_t self_id = worker_id_;

    // 用 Priority 而非 0/1/2 的下标：枚举覆盖完整时 switch 无需 default，
    // 且优先级顺序由枚举本身保证，加优先级时编译器会提示漏了分支
    for (auto prio : {Priority::High, Priority::Normal, Priority::Low})
    {
        for (size_t i = 0; i < max_check; ++i)
        {
            steal_round_ = (steal_round_ + 1) % n;
            auto peer = (*peers_)[steal_round_];
            if (peer->get_worker_id() == self_id)
                continue;

            std::optional<Task> t;
            switch (prio)
            {
            case Priority::High:
                t = peer->try_steal_high();
                break;
            case Priority::Normal:
                t = peer->try_steal_normal();
                break;
            case Priority::Low:
                t = peer->try_steal_low();
                break;
            }
            if (t.has_value())
            {
                steal_success_->fetch_add(1, std::memory_order_relaxed);
                return t;
            }
        }
    }

    steal_fail_->fetch_add(1, std::memory_order_relaxed);
    return std::nullopt;
}

// ========== 按优先级推入本地队列 ==========

/// 将任务推入对应优先级的本地队列（供子任务优化使用）
/// 注意：满时返回 false 且不消费 task，调用方可回退全局队列
bool WorkerThread::push_task(Task& task)
{
    switch (task.get_priority())
    {
    case Priority::High:
        if (!high_queue_.full())
            return high_queue_.push(std::move(task));
        return false;
    case Priority::Normal:
        if (!normal_queue_.full())
            return normal_queue_.push(std::move(task));
        return false;
    case Priority::Low:
        if (!low_queue_.full())
            return low_queue_.push(std::move(task));
        return false;
    }
    return false;
}

// ========== 窃取接口 ==========

/// 从本地队列窃取任务，按高→普通→低优先级尝试
std::optional<Task> WorkerThread::try_steal()
{
    auto t = high_queue_.steal();
    if (t)
        return t;
    t = normal_queue_.steal();
    if (t)
        return t;
    return low_queue_.steal();
}

/// 从高优队列窃取（供 steal_by_priority 调用）
std::optional<Task> WorkerThread::try_steal_high()
{
    return high_queue_.steal();
}

/// 从普通队列窃取（供 steal_by_priority 调用）
std::optional<Task> WorkerThread::try_steal_normal()
{
    return normal_queue_.steal();
}

/// 从低优队列窃取（供 steal_by_priority 调用）
std::optional<Task> WorkerThread::try_steal_low()
{
    return low_queue_.steal();
}

// ========== 查询 ==========

/// 获取本地三个队列的任务总数
size_t WorkerThread::queue_size() const
{
    return high_queue_.size() + normal_queue_.size() + low_queue_.size();
}

/// 获取上一次执行任务的时间点（用于弹性缩容判断空闲时长）
std::chrono::steady_clock::time_point WorkerThread::last_active_time() const
{
    return std::chrono::steady_clock::time_point{
        std::chrono::steady_clock::duration{last_active_.load(std::memory_order_acquire)}};
}

/// 空闲时长（正在执行中返回 0）
std::chrono::milliseconds WorkerThread::idle_duration() const
{
    if (is_executing_.load(std::memory_order_acquire))
    {
        return std::chrono::milliseconds{0};
    }
    auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    auto last = last_active_.load(std::memory_order_acquire);
    return std::chrono::milliseconds{std::chrono::duration_cast<std::chrono::milliseconds>(
                                         std::chrono::steady_clock::duration{now - last})
                                         .count()};
}

/// 是否正在执行任务
bool WorkerThread::is_executing() const noexcept
{
    return is_executing_.load(std::memory_order_acquire);
}

/// 查看是否有任务（快速路径：先查全局队列，再查本地三个队列）
bool WorkerThread::has_work() const
{
    if (!global_queue_->empty())
        return true;
    return !high_queue_.empty() || !normal_queue_.empty() || !low_queue_.empty();
}

// ========== 等待（EventCount 实现，无 mutex+condvar）==========

/// 等待任务（EventCount 版本，无 mutex）
void WorkerThread::wait_for_work()
{
    switch (config_.idle_mode)
    {
    case IdleMode::LowLatency:
    {
        // 第一阶段：自旋 500μs
        auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(500);
        while (std::chrono::steady_clock::now() < deadline)
        {
            if (has_work())
                return;
            cpu_relax();
        }
        // 第二阶段：让步 16 次
        for (int i = 0; i < 16; ++i)
        {
            std::this_thread::yield();
            if (has_work())
                return;
        }
        // 第三阶段：event count 短暂阻塞
        {
            uint32_t gen = event_->prepare_wait();
            if (has_work())
                return;  // 双检防丢唤醒
            event_->wait_for(gen, std::chrono::microseconds(100));
        }
        break;
    }

    case IdleMode::Balanced:
    {
        // 第一阶段：短自旋 100μs
        auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(100);
        while (std::chrono::steady_clock::now() < deadline)
        {
            if (has_work())
                return;
            cpu_relax();
        }
        // 第二阶段：event count 阻塞
        {
            uint32_t gen = event_->prepare_wait();
            if (has_work())
                return;
            event_->wait_for(gen, std::chrono::milliseconds(1));
        }
        break;
    }

    case IdleMode::LowPower:
    {
        // 不消耗 CPU，直接 event count 阻塞（无限期）
        uint32_t gen = event_->prepare_wait();
        if (has_work())
            return;  // 双检确保不丢最终唤醒
        event_->wait(gen);
        break;
    }
    }
}

}  // namespace BThreadPool
