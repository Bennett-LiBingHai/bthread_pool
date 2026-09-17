#include "bthread_pool/thread_pool.h"
#include <pthread.h>

namespace BThreadPool
{
/// 验证配置参数，不合法时直接抛异常，不做静默修正。
static void validate_config(const ThreadPoolConfig& cfg)
{
    if (cfg.core_threads == 0)
        throw std::invalid_argument("core_threads must be > 0");
    if (cfg.max_threads < cfg.core_threads)
        throw std::invalid_argument("max_threads must be >= core_threads");
    if (cfg.queue_capacity == 0)
        throw std::invalid_argument("queue_capacity must be > 0");
    if (cfg.local_queue_capacity == 0)
        throw std::invalid_argument("local_queue_capacity must be > 0");
    if (cfg.batch_size == 0 || cfg.batch_size > cfg.local_queue_capacity / 2)
        throw std::invalid_argument("batch_size must be in (0, local_queue_capacity/2]");
    if (cfg.time_wheel_slots == 0)
        throw std::invalid_argument("time_wheel_slots must be > 0");
    if (cfg.time_wheel_tick_ms == 0)
        throw std::invalid_argument("time_wheel_tick_ms must be > 0");
    if (cfg.scale_cooldown.count() <= 0)
        throw std::invalid_argument("scale_cooldown must be > 0ms");
    if (cfg.idle_timeout.count() <= 0)
        throw std::invalid_argument("idle_timeout must be > 0ms");
    if (cfg.notify_threshold == 0)
        throw std::invalid_argument("notify_threshold must be > 0");
    if (cfg.steal_max_peers == 0)
        throw std::invalid_argument("steal_max_peers must be > 0");
}

/// 使用配置构造线程池，自动创建工作线程、TimeWheel、弹性监控线程并启动。
ThreadPool::ThreadPool(const ThreadPoolConfig& config)
    : config_{config}
    , global_queue_{config.queue_capacity}
    , time_wheel_(config.time_wheel_slots, config.time_wheel_tick_ms, [this](Task t) {
        // 时间轮到期回调：将任务推入全局队列并唤醒工作线程
        global_queue_.enqueue(std::move(t));
        event_.notify_one();
    })
{
    validate_config(config_);
    create_workers();
    last_scale_time_ = std::chrono::steady_clock::now();
    running_ = true;
    time_wheel_.start();  // 启动时间轮 tick 线程
    start_monitor();      // 启动弹性扩缩容监控线程
    for (auto& worker : workers_)
    {
        worker->start();
    }
}

ThreadPool::~ThreadPool()
{
    if (running_.load(std::memory_order_acquire))
    {
        shutdown();
    }
}

/// 创建核心工作线程，预分配 max_threads 容量防止后续扩容时 vector 重分配
/// （重分配会导致 worker_ptrs_ 裸指针失效）。
void ThreadPool::create_workers()
{
    workers_.reserve(config_.max_threads);  // 预分配，保证扩容时 worker_ptrs_ 裸指针稳定
    worker_ptrs_.reserve(config_.max_threads);

    for (size_t i = 1; i <= config_.core_threads; ++i)
    {
        workers_.emplace_back(std::make_unique<WorkerThread>(
            i, config_, &global_queue_, &worker_ptrs_, &total_completed_, &steal_success_count_,
            &steal_fail_count_, &event_));
        worker_ptrs_.emplace_back(workers_.back().get());
    }
}

/// 优雅关闭：先停时间轮和监控线程，再等待工作线程完成。
void ThreadPool::shutdown()
{
    time_wheel_.stop();                                // 停止接收新延迟任务
    running_.store(false, std::memory_order_release);  // 拒绝新提交
    stop_all_workers(true);                            // drain → notify_all → join
    if (monitor_thread_.joinable())
    {
        monitor_thread_.join();
    }
}

/// 立即关闭：不 drain，强制停止所有工作线程。
void ThreadPool::shutdown_now()
{
    time_wheel_.stop_now();  // 立即停止时间轮，丢弃未到期延迟任务
    running_.store(false, std::memory_order_release);
    stop_all_workers(false);  // 不 drain → notify_all → join
    if (monitor_thread_.joinable())
    {
        monitor_thread_.join();
    }
}

/// 查询线程池是否正在运行。
bool ThreadPool::is_running() const noexcept
{
    return running_.load(std::memory_order_acquire);
}

/// 获取运行时统计快照。
/// active_workers = 正在运行的工作线程数，total_workers = 所有已创建的工作线程数（含已停止的）。
ThreadPoolStats ThreadPool::get_stats() const
{
    std::lock_guard<std::mutex> lock(workers_mtx_);
    size_t active = 0;
    for (auto& w : workers_)
    {
        if (w->is_running())
            ++active;
    }
    return ThreadPoolStats{
        total_submitted_.load(std::memory_order_relaxed),
        total_completed_.load(std::memory_order_relaxed),
        total_rejected_.load(std::memory_order_relaxed),
        steal_success_count_.load(std::memory_order_relaxed),
        steal_fail_count_.load(std::memory_order_relaxed),
        global_queue_.size(),
        active,           // active_workers: 正在运行的
        workers_.size(),  // total_workers: 所有已创建的（含已停止）
        total_batch_submissions_.load(std::memory_order_relaxed),
        total_notifications_.load(std::memory_order_relaxed),
    };
}

/// 将任务推入当前工作线程的本地队列；若不在工作线程上下文中则入全局队列。
/// 通过 thread_local WorkerThread 指针实现 O(1) 无锁查找，无需锁 workers_mtx_。
void ThreadPool::enqueue_task(Task task)
{
    auto* worker = WorkerThread::current_worker();
    if (worker && worker->is_running() && worker->push_task(task))
    {
        return;  // 入本地队列成功
    }
    // 本地队列满或不在 worker 上下文 → 回退全局
    global_queue_.enqueue(std::move(task));
}

// ================================================================
// 入队重试（供 submit 模板使用）
// ================================================================

/// 将任务入队全局队列，满时立即触发扩容并退避重试。
/// 退避窗口 ~100ms，给 try_scale_up 预留反应时间。
/// @return 入队成功返回 true，超时后仍满返回 false
bool ThreadPool::enqueue_global(Task task)
{
    if (global_queue_.enqueue(std::move(task)))
        return true;

    // 队列已满 → 立即触发扩容（不等监控周期）
    try_scale_up();

    // 退避重试：最多等 ~100ms，给新 worker 启动时间
    static constexpr int MAX_RETRIES = 20;
    for (int i = 1; i <= MAX_RETRIES; ++i)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        // 每一轮都重试同一个 task：MPMCQueue::enqueue 失败时不消费传入的
        // task（见 mpmc_queue.h），所以上一轮的 std::move 没有掏空它
        if (global_queue_.enqueue(std::move(task)))  // NOLINT(bugprone-use-after-move)
            return true;
    }
    return false;
}

// ================================================================
// 弹性扩缩容
// ================================================================

/// 启动监控线程
void ThreadPool::start_monitor()
{
    monitor_thread_ = std::thread(&ThreadPool::monitor_loop, this);
}

/// 监控线程主循环：周期性检查是否需要扩缩容。
/// 检查间隔 = scale_cooldown / 5，保证冷却期内能多次路过检测，
/// 又不会过于频繁地无效轮询。
void ThreadPool::monitor_loop()
{
    pthread_setname_np(pthread_self(), "tp_mon");
    auto check_interval = config_.scale_cooldown / 5;

    while (running_.load(std::memory_order_acquire))
    {
        // 分段 sleep，及时响应 shutdown
        for (int i = 0; i < 5 && running_.load(std::memory_order_acquire); ++i)
        {
            std::this_thread::sleep_for(check_interval);
        }

        if (!running_.load(std::memory_order_acquire))
            break;

        try_scale_up();
        try_scale_down();
    }
}

/// 尝试扩容：全局队列利用率 ≥ 75% 时，若未达上限且冷却已过则新增/复用工作线程。
void ThreadPool::try_scale_up()
{
    size_t total_slots = config_.queue_capacity;
    if (total_slots == 0)
        return;

    size_t used = global_queue_.size();
    if (used * 4 < total_slots * 3)
        return;  // 利用率 < 75%，不扩容

    // 上限检查：统计当前活跃线程数
    {
        std::lock_guard<std::mutex> lock(workers_mtx_);
        size_t active = 0;
        for (auto& w : workers_)
        {
            if (w->is_running())
                ++active;
        }
        if (active >= config_.max_threads)
            return;
    }

    // 冷却检查
    auto now = std::chrono::steady_clock::now();
    if (now - last_scale_time_ < config_.scale_cooldown)
        return;

    add_worker();
    last_scale_time_ = now;
}

/// 尝试缩容：找到非核心、未执行、空闲超时的活跃线程，停止它。
/// 不将 WorkerThread 从 vector 中移除（避免 worker_ptrs_ 裸指针/索引失效），
/// 仅 stop 其内部线程。该槽位后续可被 add_worker 复用。
void ThreadPool::try_scale_down()
{
    WorkerThread* target = nullptr;
    {
        std::lock_guard<std::mutex> lock(workers_mtx_);

        for (size_t i = config_.core_threads; i < workers_.size(); ++i)
        {
            auto& worker = workers_[i];

            if (!worker->is_running())
                continue;
            if (worker->is_executing())
                continue;
            if (worker->idle_duration() < config_.idle_timeout)
                continue;

            target = worker.get();
            break;
        }
    }

    // 锁外停止（drain → notify → join）
    if (target)
    {
        stop_one_worker(target, true);
    }
}

// ================================================================
// Worker 停止辅助函数
// ================================================================

/// 停止所有工作线程。
/// 关键顺序：先设 drain（若需要）→ 再设 running_=false → 最后 notify_all + join。
/// 所有标志必须在 notify_all 之前设好，否则 worker 被唤醒后看不到 running_==false 而重新阻塞。
void ThreadPool::stop_all_workers(bool drain)
{
    if (drain)
    {
        for (auto& worker : workers_)
        {
            worker->set_drain_on_exit();
        }
    }
    for (auto& worker : workers_)
    {
        worker->request_stop();
    }

    event_.notify_all();  // 一次性唤醒所有 worker

    for (auto& worker : workers_)
    {
        worker->join();
    }
}

/// 停止单个工作线程（供弹性缩容使用）。
void ThreadPool::stop_one_worker(WorkerThread* worker, bool drain)
{
    if (drain)
    {
        worker->set_drain_on_exit();
    }
    worker->request_stop();
    event_.notify_all();
    worker->join();
}

/// 创建或复用一个工作线程。
/// 优先在已停止的 worker 上调用 start() 重启，避免 vector 无限制增长。
/// 若所有 worker 都在运行且未达上限，则创建新实例。
void ThreadPool::add_worker()
{
    std::lock_guard<std::mutex> lock(workers_mtx_);

    // 优先复用已停止的 worker
    for (auto& worker : workers_)
    {
        if (!worker->is_running())
        {
            worker->start();
            return;
        }
    }

    // 无已停止的 worker，检查上限后创建新实例
    if (workers_.size() >= config_.max_threads)
        return;

    size_t new_id = workers_.size() + 1;  // worker_id 从 1 开始
    workers_.emplace_back(std::make_unique<WorkerThread>(
        new_id, config_, &global_queue_, &worker_ptrs_, &total_completed_, &steal_success_count_,
        &steal_fail_count_, &event_));
    worker_ptrs_.emplace_back(workers_.back().get());

    workers_.back()->start();
}

}  // namespace BThreadPool
