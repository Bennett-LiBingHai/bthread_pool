#include "thread_pool.h"

/// 使用配置构造线程池，自动创建工作线程并启动。
/// M5: 额外初始化 TimeWheel 和弹性监控线程。
ThreadPool::ThreadPool(const ThreadPoolConfig& config)
    : config_{config}
    , global_queue_{config.queue_capacity}
    , time_wheel_(config.time_wheel_slots, config.time_wheel_tick_ms,
                  [this](Task t) {
                      // 时间轮到期回调：将任务推入全局队列并唤醒工作线程
                      global_queue_.enqueue(std::move(t));
                      event_.notify_one();
                  })
{
    create_workers();
    last_scale_time_ = std::chrono::steady_clock::now();
    running_ = true;
    time_wheel_.start();      // M5: 启动时间轮 tick 线程
    start_monitor();           // M5: 启动弹性监控线程
    for (auto& worker : workers_) {
        worker->start();
    }
}

ThreadPool::~ThreadPool() {
    if (running_.load(std::memory_order_acquire)) {
        shutdown();
    }
}

/// 创建核心工作线程，预分配 max_threads 容量防止后续扩容时 vector 重分配
/// （重分配会导致 worker_ptrs_ 裸指针失效）。
void ThreadPool::create_workers() {
    workers_.reserve(config_.max_threads);  // M5: 预分配，保证裸指针稳定
    worker_ptrs_.reserve(config_.max_threads);

    for (size_t i = 1; i <= config_.core_threads; ++i) {
        workers_.emplace_back(std::make_unique<WorkerThread>(
            i, config_, &global_queue_, &worker_ptrs_,
            &total_completed_, &steal_success_count_,
            &steal_fail_count_, &event_));
        worker_ptrs_.emplace_back(workers_.back().get());
    }
}

/// 优雅关闭：先停时间轮和监控线程，再等待工作线程完成。
void ThreadPool::shutdown() {
    time_wheel_.stop();          // M5: 停止接收新延迟任务
    running_.store(false, std::memory_order_release);
    event_.notify_all();
    if (monitor_thread_.joinable()) {
        monitor_thread_.join();  // M5: 等待监控线程退出
    }
    for (auto& worker : workers_) {
        if (worker->is_running()) {
            worker->stop();      // 只 join 还在运行的线程
        }
    }
}

/// 立即关闭：先停时间轮和监控线程，再强制停止所有工作线程。
void ThreadPool::shutdown_now() {
    time_wheel_.stop_now();    // M5: 立即停止时间轮，丢弃未到期任务
    running_.store(false, std::memory_order_release);
    event_.notify_all();
    if (monitor_thread_.joinable()) {
        monitor_thread_.join();
    }
    for (auto& worker : workers_) {
        if (worker->is_running()) {
            worker->stop_now();  // 立即停止，丢弃本地队列任务
        }
    }
}

/// 查询线程池是否正在运行。
bool ThreadPool::is_running() const noexcept {
    return running_.load(std::memory_order_acquire);
}

/// 获取运行时统计快照。
/// active_workers = 正在运行的工作线程数，total_workers = 所有已创建的工作线程数（含已停止的）。
ThreadPoolStats ThreadPool::get_stats() const {
    std::lock_guard<std::mutex> lock(workers_mtx_);
    size_t active = 0;
    for (auto& w : workers_) {
        if (w->is_running()) ++active;
    }
    return ThreadPoolStats{
        total_submitted_.load(std::memory_order_acquire),
        total_completed_.load(std::memory_order_acquire),
        total_rejected_.load(std::memory_order_acquire),
        steal_success_count_.load(std::memory_order_acquire),
        steal_fail_count_.load(std::memory_order_acquire),
        global_queue_.size(),
        active,              // active_workers: 正在运行的
        workers_.size()      // total_workers: 所有已创建的（含已停止）
    };
}

/// 将任务推入当前工作线程的本地队列；若不在工作线程上下文中则入全局队列。
/// 持锁遍历 workers_，防止与 add_worker 并发修改导致数据竞争。
void ThreadPool::enqueue_task(Task task) {
    std::lock_guard<std::mutex> lock(workers_mtx_);
    auto cwi = current_worker_index();
    if (!cwi.has_value() || !workers_[*cwi]->push_task(std::move(task))) {
        global_queue_.enqueue(std::move(task));
    }
}

/// 尝试获取当前执行线程对应的工作线程索引。
/// 由于 workers_ 只增不减且预分配了 capacity，遍历期间新增元素不影响已有索引有效性。
std::optional<size_t> ThreadPool::current_worker_index() const {
    auto current_tid = std::this_thread::get_id();
    for (size_t i = 0; i < workers_.size(); ++i) {
        if (workers_[i]->is_running() && workers_[i]->get_thread_id() == current_tid) {
            return i;
        }
    }
    return std::nullopt;
}

// ================================================================
// M5: 弹性扩缩容
// ================================================================

/// 启动监控线程
void ThreadPool::start_monitor() {
    monitor_thread_ = std::thread(&ThreadPool::monitor_loop, this);
}

/// 监控线程主循环：周期性检查是否需要扩缩容。
/// 检查间隔 = scale_cooldown / 5，保证冷却期内能多次路过检测，
/// 又不会过于频繁地无效轮询。
void ThreadPool::monitor_loop() {
    auto check_interval = config_.scale_cooldown / 5;

    while (running_.load(std::memory_order_acquire)) {
        // 分段 sleep，及时响应 shutdown
        for (int i = 0; i < 5 && running_.load(std::memory_order_acquire); ++i) {
            std::this_thread::sleep_for(check_interval);
        }

        if (!running_.load(std::memory_order_acquire)) break;

        try_scale_up();
        try_scale_down();
    }
}

/// 尝试扩容：全局队列利用率 ≥ 75% 时，若未达上限且冷却已过则新增/复用工作线程。
void ThreadPool::try_scale_up() {
    size_t total_slots = config_.queue_capacity;
    if (total_slots == 0) return;

    size_t used = global_queue_.size();
    if (used * 4 < total_slots * 3) return;  // 利用率 < 75%，不扩容

    // 上限检查：统计当前活跃线程数
    {
        std::lock_guard<std::mutex> lock(workers_mtx_);
        size_t active = 0;
        for (auto& w : workers_) {
            if (w->is_running()) ++active;
        }
        if (active >= config_.max_threads) return;
    }

    // 冷却检查
    auto now = std::chrono::steady_clock::now();
    if (now - last_scale_time_ < config_.scale_cooldown) return;

    add_worker();
    last_scale_time_ = now;
}

/// 尝试缩容：找到非核心、未执行、空闲超时的活跃线程，停止它。
/// 不将 WorkerThread 从 vector 中移除（避免 worker_ptrs_ 裸指针/索引失效），
/// 仅 stop 其内部线程。该槽位后续可被 add_worker 复用。
/// 注意：在锁外调用 worker->stop()，避免持锁 join 导致死锁。
void ThreadPool::try_scale_down() {
    WorkerThread* target = nullptr;
    {
        std::lock_guard<std::mutex> lock(workers_mtx_);

        for (size_t i = config_.core_threads; i < workers_.size(); ++i) {
            auto& worker = workers_[i];

            // 已停止 → 跳过
            if (!worker->is_running()) continue;

            // 正在执行任务 → 跳过
            if (worker->is_executing()) continue;

            // 空闲不足 → 跳过
            if (worker->idle_duration() < config_.idle_timeout) continue;

            // 符合缩容条件：标记停止（不持锁 join）
            worker->request_stop();
            target = worker.get();
            break;  // 每次只缩一个，下个周期再检查
        }
    }

    // 锁外 join：run_loop 会因 running_==false 快速退出
    if (target) {
        event_.notify_all();   // 唤醒可能正在 wait_for_work 的线程
        target->stop();        // join 直到 run_loop 退出
    }
}

/// 创建或复用一个工作线程。
/// 优先在已停止的 worker 上调用 start() 重启，避免 vector 无限制增长。
/// 若所有 worker 都在运行且未达上限，则创建新实例。
void ThreadPool::add_worker() {
    std::lock_guard<std::mutex> lock(workers_mtx_);

    // 优先复用已停止的 worker
    for (auto& worker : workers_) {
        if (!worker->is_running()) {
            worker->start();
            return;
        }
    }

    // 无已停止的 worker，检查上限后创建新实例
    if (workers_.size() >= config_.max_threads) return;

    size_t new_id = workers_.size() + 1;  // worker_id 从 1 开始
    workers_.emplace_back(std::make_unique<WorkerThread>(
        new_id, config_, &global_queue_, &worker_ptrs_,
        &total_completed_, &steal_success_count_,
        &steal_fail_count_, &event_));
    worker_ptrs_.emplace_back(workers_.back().get());

    workers_.back()->start();
}
