# 线程池重构 —— 里程碑文档

从基础功能到极致性能，共六个里程碑。每个里程碑产出可编译、可运行、可验证的代码。

---

## 里程碑总览

```
M1 ──── M2 ──── M3 ──── M4 ──── M5 ──── M6
基础    任务    工作    无锁    高级     极致
类型    提交    窃取    队列    调度     性能
```

| 里程碑 | 主题 | 核心产出 | 性能目标 |
|--------|------|---------|---------|
| M1 | 基础类型与队列 | Task + MPMC锁队列 + SPSC锁队列 | 正确性优先 |
| M2 | 任务提交与执行 | ThreadPool + WorkerThread + future/promise | 单任务正确执行 |
| M3 | 工作窃取调度 | run_loop 三级取任务 + 空闲策略 | 多核正确并发 |
| M4 | 无锁队列 | MPMC/SPSC Lock-free + ABA保护 + 缓存行对齐 | 短任务吞吐 50万+/s |
| M5 | 高级调度 | 优先级三级队列 + 延迟任务TimeWheel + 弹性扩缩容 | 吞吐 150万+/s |
| M6 | 极致性能 | SBO类型擦除 + CPU亲和 + NUMA感知 + 协程 | 吞吐 300万+/s |

---

## M1: 基础类型与队列

**目标**：定义所有基础类型，实现有锁但正确的队列。

### 1.1 重命名并修复 Task

**文件**：`include/task.h` + `src/task.cpp`（替代 task_wrapper.h/cpp）

**变更**：
- 类名 `TaskWrapper` → `Task`
- 修复 `is_ready()`：`>` → `>=`
- getter 加 `const`：`priority() const`、`id() const`
- 构造函数参数 `const uint64_t&` → `uint64_t`（小类型传值）
- 添加默认构造函数（队列预分配需要）
- 异常处理改为 `std::cerr` 输出，保留 catch-all 作为最后防线

```cpp
class Task {
public:
    using Callable = std::function<void()>;

    Task() = default;
    Task(uint64_t id, Callable callable,
         Priority priority = Priority::Normal,
         std::chrono::steady_clock::time_point exec_time
             = std::chrono::steady_clock::now());

    // 移动语义
    Task(Task&&) noexcept = default;
    Task& operator=(Task&&) noexcept = default;
    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    void operator()();
    bool is_ready() const noexcept;      // >= 修复
    Priority priority() const noexcept;   // const
    uint64_t id() const noexcept;         // const

private:
    uint64_t task_id_ = 0;
    Callable callable_;
    Priority priority_ = Priority::Normal;
    std::chrono::steady_clock::time_point execute_time_{};
};
```

### 1.2 MPMCQueue（有锁版本）

**文件**：`include/mpmc_queue.h`（header-only）

**设计**：
- `std::vector<Task>` 环形缓冲区，预分配
- `std::mutex` + `std::condition_variable` 保护
- `enqueue(Task)` / `dequeue()` / `dequeue_batch(size_t)`
- 容量满时 `enqueue` 返回 false

```cpp
class MPMCQueue {
public:
    explicit MPMCQueue(size_t capacity);
    bool enqueue(Task task);
    std::optional<Task> dequeue();
    std::vector<Task> dequeue_batch(size_t max_count);
    size_t size() const;
    bool empty() const;

private:
    mutable std::mutex mtx_;
    std::vector<Task> buffer_;
    size_t head_ = 0;
    size_t tail_ = 0;
    size_t count_ = 0;
    size_t capacity_;
};
```

### 1.3 WorkStealingQueue（有锁版本）

**文件**：`include/work_stealing_queue.h`（header-only）

```cpp
class WorkStealingQueue {
public:
    explicit WorkStealingQueue(size_t capacity);
    bool push_front(Task task);
    std::optional<Task> pop_front();
    std::optional<Task> pop_back();
    size_t size() const;
    bool empty() const;

private:
    mutable std::mutex mtx_;
    std::vector<Task> buffer_;
    size_t head_ = 0;
    size_t tail_ = 0;
    size_t count_ = 0;
    size_t capacity_;
};
```

### 1.4 清理

- `include/scheduler.h` — **删除**
- `include/memory_pool.h` — **删除**
- `src/task_wrapper.cpp` — **删除**（替换为 task.cpp）

### 1.5 验证

- [ ] 编译通过
- [ ] 单线程入队/出队正确
- [ ] 多线程入队/出队无 data race（TSan 验证）

---

## M2: 任务提交与执行

**目标**：ThreadPool 能接收任务、返回 future、工作线程能执行任务并正确设置 promise。

### 2.1 ThreadPool 主体

**文件**：`include/thread_pool.h` + `src/thread_pool.cpp`

**submit 模板实现**（header-only）：

```cpp
template <typename F, typename... Args>
[[nodiscard]] auto submit(F&& func, Args&&... args)
    -> std::future<std::invoke_result_t<F, Args...>>
{
    using R = std::invoke_result_t<F, Args...>;

    if (!running_.load(std::memory_order_acquire)) {
        throw std::runtime_error("ThreadPool is not running");
    }

    // promise 在 lambda 中通过 shared_ptr 存活
    auto promise = std::make_shared<std::promise<R>>();
    auto future = promise->get_future();

    // 绑定用户函数，捕获 promise
    auto callable = [promise = std::move(promise),
                     bound = std::bind(std::forward<F>(func),
                                       std::forward<Args>(args)...)]() mutable {
        try {
            if constexpr (std::is_void_v<R>) {
                bound();
                promise->set_value();
            } else {
                promise->set_value(bound());
            }
        } catch (...) {
            promise->set_exception(std::current_exception());
        }
    };

    uint64_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
    Task task(id, std::move(callable));

    bool enqueued = global_queue_.enqueue(std::move(task));
    if (!enqueued) {
        total_rejected_.fetch_add(1, std::memory_order_relaxed);
        throw std::runtime_error("Task queue is full");
    }

    total_submitted_.fetch_add(1, std::memory_order_relaxed);
    return future;
}
```

**ThreadPool 构造/析构**（src/thread_pool.cpp）：

```cpp
ThreadPool::ThreadPool(const ThreadPoolConfig& config)
    : config_(config)
    , global_queue_(config.queue_capacity)
    , running_(false)
{
    running_.store(true, std::memory_order_release);
    workers_.reserve(config.core_threads);
    worker_ptrs_.reserve(config.core_threads);
    for (size_t i = 0; i < config.core_threads; ++i) {
        workers_.emplace_back(std::make_unique<WorkerThread>(
            i, config_, &global_queue_, &worker_ptrs_,
            &total_completed_, &steal_success_count_,
            &steal_fail_count_, &pool_cv_));
        worker_ptrs_.push_back(workers_.back().get());
    }
    for (auto& w : workers_) {
        w->start();
    }
}
```

**submit_with_priority 和 submit_delayed**：

```cpp
// 带优先级的提交（M2 阶段优先级暂不生效，M5 才实现三级队列）
template <typename F, typename... Args>
[[nodiscard]] auto submit_with_priority(Priority priority, F&& func, Args&&... args)
    -> std::future<std::invoke_result_t<F, Args...>>
{
    // 与 submit 相同结构，task 带上 priority 标记
    using R = std::invoke_result_t<F, Args...>;
    // ...同 submit 模板...
    Task task(id, std::move(callable), priority);  // 传入优先级
    // ...入队...
}

// 延迟任务提交（M2 使用简单的 sleep 模拟，M5 才接入 TimeWheel）
template <typename F, typename... Args>
[[nodiscard]] auto submit_delayed(std::chrono::milliseconds delay,
                                   F&& func, Args&&... args)
    -> std::future<std::invoke_result_t<F, Args...>>
{
    using R = std::invoke_result_t<F, Args...>;
    auto exec_time = std::chrono::steady_clock::now() + delay;
    // Task 带有延迟执行时间，M2 阶段由工作线程检查 is_ready()
    // M5 阶段由 TimeWheel 管理
    Task task(id, std::move(callable), Priority::Normal, exec_time);
    // ...
}
```

### 2.2 WorkerThread（简化版）

**文件**：`include/worker_thread.h` + `src/worker_thread.cpp`

```cpp
class WorkerThread {
public:
    WorkerThread(size_t id, const ThreadPoolConfig& config,
                 MPMCQueue* global_queue,
                 std::vector<WorkerThread*>* peers,
                 std::atomic<uint64_t>* completed_counter,
                 std::atomic<uint64_t>* steal_success,
                 std::atomic<uint64_t>* steal_fail,
                 std::condition_variable* pool_cv);
    ~WorkerThread();

    void start();
    void stop();
    bool push_task(Task task);
    std::optional<Task> try_steal();
    size_t queue_size() const;

private:
    void run_loop();

    size_t worker_id_;
    ThreadPoolConfig config_;
    WorkStealingQueue local_queue_;
    std::thread thread_;
    std::atomic<bool> running_{false};

    // 非拥有指针（ThreadPool 生命周期长于 Worker）
    MPMCQueue* global_queue_;
    std::vector<WorkerThread*>* peers_;
    std::atomic<uint64_t>* completed_counter_;
    std::atomic<uint64_t>* steal_success_;
    std::atomic<uint64_t>* steal_fail_;
    std::condition_variable* pool_cv_;
};
```

**run_loop（M2 简化版）**：

```cpp
void WorkerThread::run_loop() {
    while (running_.load(std::memory_order_acquire)) {
        std::optional<Task> task;

        // 1. 本地队列
        task = local_queue_.pop_front();

        // 2. 全局队列
        if (!task) task = global_queue_->dequeue();

        // 3. 执行或等待
        if (task) {
            // 延迟任务检查
            if (!task->is_ready()) {
                local_queue_.push_front(std::move(*task));
                std::this_thread::sleep_for(std::chrono::microseconds(100));
                continue;
            }
            (*task)();
            completed_counter_->fetch_add(1, std::memory_order_relaxed);
        } else {
            // 简单等待
            std::unique_lock lock(wait_mtx_);
            pool_cv_->wait_for(lock, std::chrono::milliseconds(1));
        }
    }
}
```

### 2.3 验证

- [ ] 编译通过
- [ ] `submit` 返回正确 future 值
- [ ] 异常通过 future 正确传播
- [ ] `shutdown()` 优雅退出，所有线程 join
- [ ] `shutdown_now()` 立即退出
- [ ] `is_running()` 状态正确
- [ ] `get_stats()` 返回有效数据

---

## M3: 工作窃取调度

**目标**：实现完整的三级取任务策略 + 三种空闲模式。

### 3.1 run_loop 三级取任务

```
本地队列(front) → 全局批量拉取 → 随机窃取(back) → 空闲等待
```

```cpp
void WorkerThread::run_loop() {
    while (running_.load(std::memory_order_acquire)) {
        std::optional<Task> task;

        // Level 1: 本地队列（O(1)，最快路径）
        task = local_queue_.pop_front();

        // Level 2: 全局队列批量拉取（摊销成本）
        if (!task) {
            auto batch = global_queue_->dequeue_batch(config_.batch_size);
            if (!batch.empty()) {
                task = std::move(batch[0]);           // 第一个立即执行
                for (size_t i = 1; i < batch.size(); ++i) {
                    local_queue_.push_front(std::move(batch[i]));
                }
            }
        }

        // Level 3: 随机窃取
        if (!task && config_.enable_work_stealing) {
            task = try_steal_from_random();
        }

        // 执行或等待
        if (task) {
            (*task)();
            completed_counter_->fetch_add(1, std::memory_order_relaxed);
        } else {
            wait_for_work();
        }
    }
}
```

### 3.2 窃取算法

```cpp
std::optional<Task> WorkerThread::try_steal_from_random() {
    const size_t peer_count = peers_->size();
    if (peer_count <= 1) return std::nullopt;

    // 随机起点 + 轮询，避免多线程同时窃取同一目标
    static thread_local std::mt19937 rng(std::random_device{}());
    size_t start = std::uniform_int_distribution<size_t>{0, peer_count - 1}(rng);

    for (size_t i = 0; i < peer_count; ++i) {
        size_t idx = (start + i) % peer_count;
        if (idx == worker_id_) continue;

        auto stolen = (*peers_)[idx]->try_steal();
        if (stolen) {
            steal_success_->fetch_add(1, std::memory_order_relaxed);
            return stolen;
        }
    }
    steal_fail_->fetch_add(1, std::memory_order_relaxed);
    return std::nullopt;
}
```

### 3.3 三级空闲策略

```cpp
void WorkerThread::wait_for_work() {
    switch (config_.idle_mode) {
    case IdleMode::LowLatency: {
        // 自旋 500μs → yield × 16 → 短暂阻塞
        auto start = std::chrono::steady_clock::now();
        while (std::chrono::steady_clock::now() - start < std::chrono::microseconds(500)) {
            if (local_queue_.size() > 0 || !global_queue_->empty()) return;
            _mm_pause();
        }
        for (int i = 0; i < 16; ++i) {
            std::this_thread::yield();
            if (local_queue_.size() > 0 || !global_queue_->empty()) return;
        }
        [[fallthrough]];
    }
    case IdleMode::Balanced: {
        auto start = std::chrono::steady_clock::now();
        while (std::chrono::steady_clock::now() - start < std::chrono::microseconds(100)) {
            if (local_queue_.size() > 0 || !global_queue_->empty()) return;
            _mm_pause();
        }
        pool_cv_->wait_for(lock, std::chrono::milliseconds(1));
        break;
    }
    case IdleMode::LowPower: {
        pool_cv_->wait(lock);
        break;
    }
    }
}
```

### 3.4 子任务优化

工作线程内部再次调用 `submit` 时，直接推入本地队列而非全局队列：

```cpp
void ThreadPool::enqueue_task(Task task) {
    if (auto idx = current_worker_index(); idx.has_value()) {
        auto& worker = workers_[*idx];
        if (worker->push_task(std::move(task))) {
            return;  // 本地入队成功
        }
    }
    // fallback：全局队列
    global_queue_.enqueue(std::move(task));
    pool_cv_.notify_one();
}
```

### 3.5 验证

- [ ] 4 线程提交 10000 个任务，全部正确执行
- [ ] `steal_success_count > 0`（确认发生过窃取）
- [ ] 三种空闲模式可切换，行为符合预期
- [ ] 工作线程内 submit 直接走本地队列
- [ ] 长稳运行无死锁

---

## M4: 无锁队列

**目标**：将所有队列改为无锁实现，加入 ABA 保护、缓存行对齐、正确内存序。

### 4.1 WorkStealingQueue 无锁（Chase-Lev Deque，镜像版）

**算法**：基于 Chase & Lev 1995 "Work Stealing" 论文，采用**镜像版**（与论文原始版 head/tail 角色互换）：

- **Owner 操作 tail 端**：`push` 插入 tail（LIFO），`pop` 从 tail 移除（LIFO）—— 利用 cache 局部性
- **Thief 操作 head 端**：`steal` 从 head 移除（FIFO，取最老任务）—— 减少与 owner 竞争

`head_` 和 `tail_` 单调递增，通过 `& mask_` 映射到环形缓冲区。`alignas(64)` 防止 false sharing。

**文件**：`include/work_stealing_queue.h` + `src/work_stealing_queue.cpp`

```cpp
class WorkStealingQueue {
public:
    explicit WorkStealingQueue(size_t capacity) {
        // 向上取整到 2 的幂（mask_ = capacity_ - 1 用于位与取模）
        capacity_ = 1;
        while (capacity_ < capacity) capacity_ <<= 1;
        mask_ = capacity_ - 1;
        buffer_.resize(capacity_);
    }

    // === Owner 操作（tail 端）===

    // push: tail 插入，LIFO
    bool push(Task task) noexcept {
        size_t t = tail_.load(std::memory_order_relaxed);
        size_t h = head_.load(std::memory_order_acquire);
        if (t - h >= capacity_) return false;       // 满
        buffer_[t & mask_] = std::move(task);
        tail_.store(t + 1, std::memory_order_release);
        return true;
    }

    // pop: tail 移除，LIFO
    std::optional<Task> pop() noexcept {
        size_t t = tail_.load(std::memory_order_relaxed);
        size_t h = head_.load(std::memory_order_acquire);
        if (t == h) return std::nullopt;            // 空
        t = t - 1;
        tail_.store(t, std::memory_order_release);  // 声明意图
        h = head_.load(std::memory_order_acquire);  // 检查竞争
        if (h <= t) {                               // h==t 安全（thief 不偷最后一个）
            return std::move(buffer_[t & mask_]);
        }
        // h > t：thief 已抢走最后一个，回退不读 buffer
        tail_.store(t + 1, std::memory_order_release);
        return std::nullopt;
    }

    // === Thief 操作（head 端）===

    // steal: head 移除，FIFO（取最老任务）
    std::optional<Task> steal() noexcept {
        size_t h = head_.load(std::memory_order_acquire);
        size_t t = tail_.load(std::memory_order_acquire);
        if (h >= t) return std::nullopt;            // 空
        Task task = std::move(buffer_[h & mask_]);   // 乐观读取
        if (head_.compare_exchange_strong(h, h + 1,
                std::memory_order_release, std::memory_order_relaxed))
            return task;                             // CAS 成功
        return std::nullopt;                         // 被其他 thief 抢先
    }

    size_t size() const noexcept {
        int64_t s = static_cast<int64_t>(tail_.load(std::memory_order_relaxed))
                  - static_cast<int64_t>(head_.load(std::memory_order_relaxed));
        return s < 0 ? 0 : static_cast<size_t>(s);
    }
    bool empty() const noexcept { return size() == 0; }

private:
    alignas(64) std::atomic<size_t> head_{0};  // thief CAS 操作端
    alignas(64) std::atomic<size_t> tail_{0};  // owner 操作端（push/pop）
    size_t capacity_;
    size_t mask_;
    std::vector<Task> buffer_;
};
```

**关键竞态分析** — `pop()` 与 `steal()` 抢最后一个元素：

```
Owner pop()                          Thief steal()
─────────────────────────────────────────────────────────────
tail_.store(t)     // claim          h = head_  (== t-1)
h = head_  (== t-1)                 task = buffer_[h]  // 乐观读
if (h < t) ...                      CAS head_ h→h+1  ← 成功！
                                    返回 task ✓
if (h < t) → false (h == t-1 < t? NO, h+1 == t after CAS, 但比较时 t 已定)
```

> 关键：`pop()` 中 `h` 是在 `tail_.store()` 之后重新读取的。
> thief 在 `h >= t` 时放弃（不窃取最后一个元素），因此 `h == t` 是安全的。
> 只有 `h > t` 时说明 thief 已 CAS 超过 owner，需回退。

**内存序分析**：
| 操作 | head 内存序 | tail 内存序 | 原因 |
|------|------------|------------|------|
| push | acquire (读 thief) | relaxed (读自身) → release (写) | 需要看到 thief 最新 head 判断是否满 |
| pop | acquire (重读，查竞争) | relaxed (读自身) → release (写) | release 让 thief 看到 task 写入 |
| steal | acquire (读 owner) → release (CAS) | acquire (读 owner) | release 让 owner 看到 head 前进；acquire 看到 task 数据 |

> 与经典论文版本的差异：经典版 owner 操作 head（LIFO push/pop），thief 操作 tail（FIFO steal）。
> 本实现镜像交换，使 owner 始终操作 tail（更符合直觉：tail 入队 = push），语义等价。

### 4.2 MPMCQueue 无锁（Vyukov Sequence-Cell 算法）

**算法**：Dmitry Vyukov 的 bounded MPMC queue，基于槽位序列号实现无锁并发 + 天然防 ABA。

**文件**：`include/mpmc_queue.h` + `src/mpmc_queue.cpp`

**设计要点**：
- 每个 `Slot` 包含 `atomic<size_t> sequence` + `Task data`，整结构体 `alignas(64)` 防 false sharing
- Sequence 三重角色：**槽位所有权声明**、**数据就绪标志**、**ABA 保护**
- 生产者 CAS 抢占 `tail` 后写入 slot，消费者 CAS 抢占 `head` 后读取 slot
- 构造函数用 `reserve` + `emplace_back`（`atomic<size_t>` 不可拷贝/移动，`resize` 不适用）

```cpp
class MPMCQueue {
public:
    explicit MPMCQueue(size_t capacity) {
        capacity_ = 1;
        while (capacity_ < capacity) capacity_ <<= 1;
        mask_ = capacity_ - 1;
        buffer_.reserve(capacity_);
        for (size_t i = 0; i < capacity_; ++i) {
            buffer_.emplace_back();
            buffer_[i].sequence.store(i, std::memory_order_relaxed);
        }
    }

    bool enqueue(Task task) noexcept {
        size_t pos = tail_.load(std::memory_order_relaxed);
        for (;;) {
            auto& slot = buffer_[pos & mask_];
            size_t seq = slot.sequence.load(std::memory_order_acquire);
            if (seq == pos) {                           // 槽位可写
                if (tail_.compare_exchange_weak(pos, pos + 1,
                        std::memory_order_relaxed, std::memory_order_relaxed)) {
                    slot.data = std::move(task);        // 写入数据
                    slot.sequence.store(pos + 1, std::memory_order_release);  // 发布
                    return true;
                }
            } else if (seq < pos) {
                return false;                           // 队列满
            } else {
                pos = tail_.load(std::memory_order_relaxed);  // 落后，重读
            }
        }
    }

    std::optional<Task> dequeue() noexcept {
        size_t pos = head_.load(std::memory_order_relaxed);
        for (;;) {
            auto& slot = buffer_[pos & mask_];
            size_t seq = slot.sequence.load(std::memory_order_acquire);
            if (seq == pos + 1) {                       // 槽位有数据可读
                if (head_.compare_exchange_weak(pos, pos + 1,
                        std::memory_order_relaxed, std::memory_order_relaxed)) {
                    Task task = std::move(slot.data);
                    slot.sequence.store(pos + capacity_,  // 释放槽位
                                        std::memory_order_release);
                    return task;
                }
            } else if (seq <= pos) {
                return std::nullopt;                    // 队列空
            } else {
                pos = head_.load(std::memory_order_relaxed);  // 落后，重读
            }
        }
    }

    std::vector<Task> dequeue_batch(size_t max_count) { /* 逐元素 dequeue */ }

    // 精确 size/empty（非 approx，算法保证语义）
    size_t size() const noexcept { /* head/tail 差值 */ }
    bool empty() const noexcept { return size() == 0; }

private:
    struct alignas(64) Slot {                            // 整行对齐防 false sharing
        std::atomic<size_t> sequence;
        Task data;
    };

    alignas(64) std::atomic<size_t> head_{0};
    alignas(64) std::atomic<size_t> tail_{0};
    size_t capacity_;
    size_t mask_;
    std::vector<Slot> buffer_;
};
```

**Vyukov Sequence-Cell 状态机**：

| Sequence 值 | 含义 |
|-------------|------|
| `seq == pos` | 槽位空闲，生产者可写入 |
| `seq == pos + 1` | 槽位有数据，消费者可读取 |
| `seq > pos + 1` (且 < pos + capacity_) | 正在被操作（另一个生产者/消费者已 CAS 但未写 sequence） |
| `seq <= pos`（消费者视角）| 槽位已被消费过，队列空到此处 |
| `seq < pos`（生产者视角）| 槽位尚未被消费，队列满 |

**ABA 保护**：sequence 每完整一圈至少递增 `capacity_`（dequeue 写 `pos + capacity_`）。同一个 `pos & mask_` 位置再次出现相同 sequence 需要 `capacity_` 轮完整操作，不会在实际运行中发生，无需额外 tag bits。

### 4.3 EventCount（无锁等待/唤醒机制）

**目标**：替代 `std::condition_variable` + `std::mutex`，与无锁队列配合实现 idle worker 的等待与唤醒，消除 mutex 争用。

**文件**：`include/event_count.h` + `src/event_count.cpp`

**核心原理** — 基于 generation counter 的 wait-free notify：

```
prepare_wait()  →  双检 has_work()  →  wait(gen) / wait_for(gen, timeout)
                   ↑                            ↑
              (防止通知已到达但忽略)     (gen 不匹配 → 立即返回，不阻塞)
```

- `prepare_wait()` 读取当前 counter 值作为 "生成号"
- `notify_one()` / `notify_all()` 递增 counter + 唤醒 OS 等待者
- `wait(gen)` 检查 counter 是否已变化：若 `count_ != gen` 立即返回（通知在等待前已到达）；否则阻塞

**关键设计**：
- 使用 `uint32_t` 而非 `size_t`（Windows `WaitOnAddress` 必须是 `uint32_t`；Linux futex 建议 32-bit 对齐）
- `alignas(64)` 防止 counter 与相邻数据 false sharing
- 三平台后端，编译期通过 `#if` 选择：

```cpp
class EventCount {
public:
    /// 准备等待：返回当前 generation，用于后续 wait() 调用
    uint32_t prepare_wait() const noexcept {
        return count_.load(std::memory_order_acquire);
    }

    /// 阻塞等待直到 notify 发生
    void wait(uint32_t expected) noexcept;

    /// 带超时的阻塞等待
    /// @return true 如果被唤醒，false 如果超时
    bool wait_for(uint32_t expected, std::chrono::microseconds timeout) noexcept;

    /// 唤醒一个等待者
    void notify_one() noexcept;

    /// 唤醒所有等待者
    void notify_all() noexcept;

private:
    void wake_one() noexcept;    // 平台相关实现
    void wake_all() noexcept;
    void wait_internal() noexcept;  // 平台相关阻塞原语

    alignas(64) std::atomic<uint32_t> count_{0};

#if !EC_USE_FUTEX && !EC_USE_WAITONADDRESS  // fallback only
    std::mutex mtx_;
    std::condition_variable cv_;
#endif
};
```

**三平台后端实现**：

| 平台 | 宏 | 阻塞原语 | 唤醒原语 |
|------|-----|---------|---------|
| Linux (futex) | `EC_USE_FUTEX` | `syscall(SYS_futex, FUTEX_WAIT_PRIVATE)` | `syscall(SYS_futex, FUTEX_WAKE_PRIVATE)` |
| Windows 8+ | `EC_USE_WAITONADDRESS` | `WaitOnAddress()` | `WakeByAddressSingle()` / `WakeByAddressAll()` |
| 其他 (fallback) | 两者均未定义 | `std::condition_variable::wait()` + mutex | `condition_variable::notify_one/all()` |

**通知/等待时序保证**（以 fallback CV 为例）：

```cpp
// notify_one:            // wait_internal:
lock mtx_                 lock mtx_
count_++                    if (count_ != expected) return; // 已变化
cv_.notify()              cv_.wait()
unlock mtx_               unlock mtx_
```

> 先锁后自增：要么 consumer 在 `wait` 前看到新 count 而跳过阻塞，要么 consumer 已进入 `wait` 而被 `cv_.notify()` 唤醒。不会丢失唤醒。

**WorkerThread 中的使用模式**：

```cpp
// LowPower 模式（无限等）
uint32_t gen = event_->prepare_wait();
if (has_work()) return;        // 双检
event_->wait(gen);             // 无人通知则永远阻塞，无丢唤醒风险

// Balanced 模式（超时等）
uint32_t gen = event_->prepare_wait();
if (has_work()) return;
event_->wait_for(gen, std::chrono::milliseconds(1));

// LowLatency 模式（自旋 → yield → 短超时等）
// ... 自旋 + yield ...
uint32_t gen = event_->prepare_wait();
if (has_work()) return;
event_->wait_for(gen, std::chrono::microseconds(100));
```

**所有权**：`notify_all()` 由 `ThreadPool::shutdown()` / `shutdown_now()` 调用（单点集中通知），`notify_one()` 由 `ThreadPool::submit()` 模板调用（每次新任务入队唤醒一个 worker）。`WorkerThread::stop()` 不通知 —— 它只设置标志位 + join。

### 4.4 验证

- [ ] TSan（Thread Sanitizer）零告警
- [ ] MPMC enqueue/dequeue 高并发下正确（多生产者-多消费者）
- [ ] SPSC push/pop/steal 高并发下正确（owner + 多 thief）
- [ ] 队列满/空边界条件
- [ ] `dequeue_batch` 批量拉取正确
- [ ] EventCount 三平台编译通过，CV fallback 正确工作
- [ ] 三种空闲模式在 EventCount 下行为正确（LowPower/Balanced/LowLatency）
- [ ] shutdown 正确唤醒所有等待线程
- [ ] 性能基准：M3（有锁）vs M4（无锁 + EventCount），吞吐提升 ≥ 3x

---

## M5: 高级调度

**目标**：三级优先级队列、延迟任务时间轮、弹性扩缩容。

### 5.1 优先级调度

每个 WorkerThread 持有三个 WorkStealingQueue：

```cpp
class WorkerThread {
private:
    WorkStealingQueue high_queue_;
    WorkStealingQueue normal_queue_;
    WorkStealingQueue low_queue_;

    // 防饥饿：每 STARVATION_INTERVAL 次高优先级后强制取一次低优先级
    uint32_t starvation_counter_ = 0;
    static constexpr uint32_t STARVATION_INTERVAL = 10;
};
```

**取任务优先级顺序**：

```cpp
std::optional<Task> WorkerThread::fetch_task() {
    // 优先级取任务
    std::optional<Task> task;

    task = high_queue_.pop_front();
    if (task) { starvation_counter_++; return task; }

    // 防饥饿：每 10 次高优任务，强制检查低优
    if (starvation_counter_ >= STARVATION_INTERVAL) {
        task = low_queue_.pop_front();
        if (task) { starvation_counter_ = 0; return task; }
    }

    task = normal_queue_.pop_front();
    if (task) return task;

    task = low_queue_.pop_front();
    if (task) return task;

    // 全局批量拉取
    auto batch = global_queue_->dequeue_batch(config_.batch_size);
    if (!batch.empty()) {
        distribute_batch(std::move(batch));
        return pop_any_local();
    }

    // 窃取（也按优先级搜索）
    return steal_by_priority();
}

void WorkerThread::distribute_batch(std::vector<Task> batch) {
    for (auto& t : batch) {
        switch (t.priority()) {
        case Priority::High:   high_queue_.push_front(std::move(t)); break;
        case Priority::Normal: normal_queue_.push_front(std::move(t)); break;
        case Priority::Low:    low_queue_.push_front(std::move(t)); break;
        }
    }
}
```

### 5.2 TimeWheel 延迟任务（完整修复版）

**修复当前代码中的所有 bug**：OOB、没有 wrap、`stop()` 不 join、持锁执行任务、单例模式。

```cpp
class TimeWheel {
public:
    using TaskSink = std::function<void(Task)>;

    TimeWheel(size_t slot_count, size_t tick_ms, TaskSink sink);
    ~TimeWheel();

    void start();
    void stop();   // 包含 thread join（修复 bug）
    void add_task(std::chrono::milliseconds delay, Task task);

private:
    void tick();

    size_t slot_count_;
    size_t tick_ms_;
    size_t current_slot_ = 0;
    std::vector<std::list<Task>> slots_;
    TaskSink sink_;         // 到期任务回调 → ThreadPool::enqueue_task
    std::thread tick_thread_;
    std::atomic<bool> running_{false};
    std::mutex mtx_;
    std::condition_variable cv_;
};
```

**关键修复要点**：

```cpp
// tick() 不持锁执行任务，改为推入队列
void TimeWheel::tick() {
    std::list<Task> ready_tasks;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        // splice: O(1) 将整个 slot 链表移出
        ready_tasks.splice(ready_tasks.end(), slots_[current_slot_]);
        current_slot_ = (current_slot_ + 1) % slot_count_;  // 修复：wrap
    }
    // 不持锁，将到期任务推入目标队列
    for (auto& task : ready_tasks) {
        sink_(std::move(task));
    }
}

// add_task 正确的 slot 计算
void TimeWheel::add_task(std::chrono::milliseconds delay, Task task) {
    std::lock_guard<std::mutex> lock(mtx_);
    size_t ticks = delay.count() / tick_ms_;
    size_t slot = (current_slot_ + ticks) % slot_count_;  // 修复：wrap
    slots_[slot].push_back(std::move(task));
    cv_.notify_one();
}

// stop() 正确 join 线程
void TimeWheel::stop() {
    {
        std::lock_guard<std::mutex> lock(mtx_);
        running_.store(false, std::memory_order_release);
    }
    cv_.notify_all();
    if (tick_thread_.joinable()) {
        tick_thread_.join();  // 修复：join 线程
    }
}

// 修复：删除被错误声明为 operator() 的 copy/move delete
TimeWheel(const TimeWheel&) = delete;
TimeWheel& operator=(const TimeWheel&) = delete;
TimeWheel(TimeWheel&&) = delete;
TimeWheel& operator=(TimeWheel&&) = delete;
```

**ThreadPool 集成**：

```cpp
// ThreadPool 构造中
time_wheel_ = TimeWheel(config_.time_wheel_slots, config_.time_wheel_tick_ms,
    [this](Task task) {
        // 到期回调：推入工作队列而非直接执行
        global_queue_.enqueue(std::move(task));
    });
time_wheel_.start();

// submit_delayed 实现
template <typename F, typename... Args>
[[nodiscard]] auto submit_delayed(std::chrono::milliseconds delay,
                                   F&& func, Args&&... args)
    -> std::future<std::invoke_result_t<F, Args...>>
{
    using R = std::invoke_result_t<F, Args...>;

    auto promise = std::make_shared<std::promise<R>>();
    auto future = promise->get_future();

    auto callable = [promise, bound = std::bind(std::forward<F>(func),
                                                 std::forward<Args>(args)...)]() mutable {
        try {
            if constexpr (std::is_void_v<R>) {
                bound(); promise->set_value();
            } else {
                promise->set_value(bound());
            }
        } catch (...) {
            promise->set_exception(std::current_exception());
        }
    };

    uint64_t id = next_task_id_.fetch_add(1, std::memory_order_relaxed);
    Task task(id, std::move(callable));

    time_wheel_.add_task(delay, std::move(task));  // 交给时间轮
    return future;
}
```

### 5.3 弹性扩缩容

```cpp
class ThreadPool {
private:
    void try_scale_up();
    void try_scale_down();
    void add_worker();
    void remove_idle_workers();

    std::atomic<size_t> active_workers_;          // 当前活跃
    std::atomic<std::chrono::steady_clock::rep> last_scale_time_;  // 冷却窗口
    static constexpr auto SCALE_COOLDOWN = std::chrono::seconds(5);
};

void ThreadPool::try_scale_up() {
    if (workers_.size() >= config_.max_threads) return;

    size_t backlog = global_queue_.size_approx();
    size_t threshold = config_.queue_capacity * 3 / 4;

    if (backlog >= threshold) {
        auto now = std::chrono::steady_clock::now().time_since_epoch().count();
        auto last = last_scale_time_.load(std::memory_order_relaxed);
        if (now - last >= SCALE_COOLDOWN.count()) {
            add_worker();
            last_scale_time_.store(now, std::memory_order_relaxed);
        }
    }
}

void ThreadPool::try_scale_down() {
    if (workers_.size() <= config_.core_threads) return;

    // 由独立监控线程定期检查
    // 空闲超过 idle_timeout 的非核心线程标记退出
    auto now = std::chrono::steady_clock::now();
    for (size_t i = config_.core_threads; i < workers_.size(); ) {
        if (workers_[i]->idle_duration() > config_.idle_timeout) {
            workers_[i]->stop();
            workers_.erase(workers_.begin() + i);
            worker_ptrs_.erase(worker_ptrs_.begin() + i);
        } else {
            ++i;
        }
    }
}

void ThreadPool::add_worker() {
    size_t id = workers_.size();
    auto worker = std::make_unique<WorkerThread>(
        id, config_, &global_queue_, &worker_ptrs_,
        &total_completed_, &steal_success_count_,
        &steal_fail_count_, &wake_event_);
    worker_ptrs_.push_back(worker.get());
    workers_.push_back(std::move(worker));
    workers_.back()->start();
}
```

### 5.4 验证

- [ ] 高/中/低优先级任务按预期比例执行
- [ ] 饥饿保护：低优先级任务不会无限等待
- [ ] 延迟任务在预期时间窗口内执行
- [ ] 高压下触发扩容
- [ ] 空闲后触发缩容（不低于 core_threads）
- [ ] TimeWheel 长时间运行无 OOB
- [ ] `stop()` 正确 join tick 线程
- [ ] 多实例 ThreadPool 各自独立工作

---

## M6: 极致性能

**目标**：达到设计文档中的性能基准（单任务调度延迟 ~0.3μs，峰值吞吐 > 300 万/s）。

### 6.1 自定义 SBO 类型擦除（替代 std::function）

```cpp
class Task {
    static constexpr size_t SBO_SIZE = 48;  // 覆盖绝大多数 lambda

    struct Concept {
        virtual ~Concept() = default;
        virtual void invoke() = 0;
        virtual Concept* move_to(void* buffer) = 0;
        virtual Concept* clone_to(void* buffer) const = 0;
    };

    template<typename F>
    struct Model : Concept {
        F func;

        template<typename T>
        explicit Model(T&& f) : func(std::forward<T>(f)) {}

        void invoke() override { func(); }

        Concept* move_to(void* buffer) override {
            return ::new(buffer) Model(std::move(*this));
        }

        Concept* clone_to(void* buffer) const override {
            return ::new(buffer) Model(func);  // copy
        }
    };

    alignas(std::max_align_t) char buffer_[SBO_SIZE];
    Concept* ptr_ = nullptr;

    bool is_sbo() const noexcept {
        return reinterpret_cast<void*>(ptr_) ==
               reinterpret_cast<const void*>(buffer_);
    }

public:
    Task() = default;

    template<typename F>
    Task(F&& f, uint64_t id,
         Priority priority = Priority::Normal,
         TimePoint exec_time = Clock::now())
        : task_id_(id), priority_(priority), execute_time_(exec_time)
    {
        using M = Model<std::decay_t<F>>;
        if constexpr (sizeof(M) <= SBO_SIZE &&
                      alignof(M) <= alignof(std::max_align_t)) {
            ptr_ = ::new(buffer_) M(std::forward<F>(f));
        } else {
            ptr_ = new M(std::forward<F>(f));
        }
    }

    ~Task() {
        if (ptr_) {
            ptr_->~Concept();
            if (!is_sbo()) ::operator delete(ptr_);
        }
    }

    Task(Task&& other) noexcept
        : task_id_(other.task_id_)
        , priority_(other.priority_)
        , execute_time_(other.execute_time_)
    {
        if (other.ptr_) {
            if (other.is_sbo()) {
                ptr_ = other.ptr_->move_to(buffer_);
            } else {
                ptr_ = other.ptr_;
                other.ptr_ = nullptr;
            }
        }
    }

    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            this->~Task();
            ::new(this) Task(std::move(other));
        }
        return *this;
    }

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    void operator()() {
        try {
            ptr_->invoke();
        } catch (...) {
            std::cerr << "[Task] unhandled exception\n";
        }
    }

    // ... getters ...

private:
    uint64_t task_id_ = 0;
    Priority priority_ = Priority::Normal;
    TimePoint execute_time_{};
};
```

**收益**：
- 消除 `std::function` 的类型擦除开销
- SBO 覆盖 ~95% 的任务 lambda（48 字节内）
- 调用路径：直接函数指针 → Model::invoke → lambda，无虚函数间接跳转外的额外开销
- 预期单任务调度延迟降低 20-40%

### 6.2 CPU 亲和性

```cpp
void WorkerThread::set_cpu_affinity(size_t cpu_id) {
#if defined(__linux__)
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(cpu_id % std::thread::hardware_concurrency(), &cpuset);
    pthread_setaffinity_np(thread_.native_handle(),
                           sizeof(cpu_set_t), &cpuset);
#elif defined(_WIN32)
    SetThreadAffinityMask(thread_.native_handle(),
                          DWORD_PTR(1) << (cpu_id %
                          std::thread::hardware_concurrency()));
#elif defined(__APPLE__)
    thread_affinity_policy_data_t policy = {
        static_cast<integer_t>(cpu_id % std::thread::hardware_concurrency())
    };
    thread_policy_set(pthread_mach_thread_np(thread_.native_handle()),
                      THREAD_AFFINITY_POLICY,
                      (thread_policy_t)&policy, 1);
#endif
}
```

### 6.3 内存池（可选优化）

仅当 profiling 显示 `operator new` 是瓶颈时引入，用于非 SBO 的大任务：

```cpp
class TaskAllocator {
    static constexpr size_t BLOCK_SIZE = 64;

    struct FreeNode { FreeNode* next; };

    // 线程本地空闲链表
    static thread_local FreeNode* free_list_;
    static thread_local size_t allocated_count_;

public:
    static void* allocate(size_t size);
    static void deallocate(void* ptr, size_t size);
};
```

### 6.4 批量任务优化

`submit_batch` API：减少单次提交的原子操作次数：

```cpp
template<typename Iterator>
void submit_batch(Iterator begin, Iterator end) {
    std::vector<Task> tasks;
    tasks.reserve(std::distance(begin, end));
    for (auto it = begin; it != end; ++it) {
        tasks.push_back(make_task(*it));
    }
    global_queue_.enqueue_batch(std::move(tasks));  // 批量入队
}
```

### 6.5 C++20 协程支持（可选）

```cpp
template<typename R>
struct CoTask {
    std::future<R> future;

    bool await_ready() const {
        return future.wait_for(std::chrono::seconds(0)) ==
               std::future_status::ready;
    }

    void await_suspend(std::coroutine_handle<> h) {
        std::thread([this, h]() mutable {
            future.wait();
            h.resume();
        }).detach();
    }

    R await_resume() { return future.get(); }
};

// 使用示例
template<typename F, typename... Args>
auto co_submit(ThreadPool& pool, F&& f, Args&&... args) {
    return CoTask<std::invoke_result_t<F, Args...>>{
        pool.submit(std::forward<F>(f), std::forward<Args>(args)...)
    };
}
```

### 6.6 验证

- [ ] Google Benchmark：单任务调度延迟 ≤ 0.3μs
- [ ] 峰值吞吐 ≥ 300 万任务/秒（16 核空任务）
- [ ] M5 vs M6 性能提升 ≥ 2x
- [ ] 16 核近线性扩展
- [ ] 72 小时长稳测试：零内存泄漏、无线程泄漏、无死锁
- [ ] Valgrind/ASAN 零错误

---

## 配置文件最终版

```cmake
cmake_minimum_required(VERSION 3.20)
project(thread_pool VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# 编译选项
if(CMAKE_BUILD_TYPE STREQUAL "Release")
    add_compile_options(-O3 -DNDEBUG -march=native)
endif()

find_package(Threads REQUIRED)

# 源文件
set(SRC_FILES
    ${CMAKE_SOURCE_DIR}/src/task.cpp
    ${CMAKE_SOURCE_DIR}/src/work_stealing_queue.cpp
    ${CMAKE_SOURCE_DIR}/src/mpmc_queue.cpp
    ${CMAKE_SOURCE_DIR}/src/event_count.cpp
    ${CMAKE_SOURCE_DIR}/src/worker_thread.cpp
    ${CMAKE_SOURCE_DIR}/src/thread_pool.cpp
)

# 静态库
add_library(thread_pool STATIC ${SRC_FILES})
target_include_directories(thread_pool PUBLIC include)
target_link_libraries(thread_pool PUBLIC Threads::Threads)

# 示例
add_executable(example examples/main.cpp)
target_link_libraries(example thread_pool)

# 测试（可选）
option(BUILD_TESTS "Build tests" OFF)
if(BUILD_TESTS)
    enable_testing()
    add_subdirectory(test)
endif()

# 基准测试（可选）
option(BUILD_BENCHMARKS "Build benchmarks" OFF)
if(BUILD_BENCHMARKS)
    add_subdirectory(benchmark)
endif()
```

---

## 目录结构（最终形态）

```
thread_pool/
├── include/
│   ├── task.h                   # Task 类
│   ├── thread_pool.h            # ThreadPool 主接口 + submit 模板
│   ├── thread_pool_config.h     # 配置结构体
│   ├── thread_pool_stats.h      # 统计结构体
│   ├── work_stealing_queue.h    # Chase-Lev SPSC 无锁 deque
│   ├── mpmc_queue.h             # Vyukov Sequence-Cell MPMC 无锁队列
│   ├── event_count.h            # EventCount 无锁等待/唤醒
│   ├── worker_thread.h          # 工作线程
│   ├── idle_mode.h              # 空闲模式枚举
│   └── priority.h               # 优先级枚举
├── src/
│   ├── task.cpp
│   ├── work_stealing_queue.cpp  # Chase-Lev push/pop/steal 实现
│   ├── mpmc_queue.cpp           # Vyukov enqueue/dequeue/dequeue_batch 实现
│   ├── event_count.cpp          # 平台相关 futex/WaitOnAddress/CV 后端
│   ├── worker_thread.cpp        # run_loop + 三级取任务 + EventCount 等待
│   └── thread_pool.cpp
├── examples/
│   └── main.cpp
├── test/                        # M4+ 已有
│   ├── task_test.cpp
│   ├── mpmc_queue_test.cpp
│   └── work_stealing_queue_test.cpp
├── benchmark/                   # M6 添加
├── docs/
│   ├── system-design.md
│   ├── milestones.md
│   └── class-design.html
└── CMakeLists.txt
```

---

## 各里程碑检查清单汇总

### M1: 基础类型与队列
- [ ] `include/task.h` + `src/task.cpp` 编译通过
- [ ] `include/mpmc_queue.h`（有锁）编译通过
- [ ] `include/work_stealing_queue.h`（有锁）编译通过
- [ ] 单/多线程队列操作正确

### M2: 任务提交与执行
- [ ] `include/thread_pool.h` + `src/thread_pool.cpp` 编译通过
- [ ] `include/worker_thread.h` + `src/worker_thread.cpp` 编译通过
- [ ] `submit` 返回正确 future 值
- [ ] 异常通过 future 正确传播
- [ ] `shutdown()` / `shutdown_now()` 正常退出

### M3: 工作窃取调度
- [ ] 三级取任务逻辑正确
- [ ] `steal_success_count > 0` 确认窃取发生
- [ ] 三种空闲模式可切换
- [ ] 多线程并发无死锁

### M4: 无锁队列
- [ ] TSan 零告警
- [ ] MPMC Vyukov sequence-cell enqueue/dequeue CAS 正确
- [ ] SPSC Chase-Lev 镜像版 push/pop/steal 正确
- [ ] 双端竞争（pop 回退）正确处理
- [ ] EventCount 三平台编译通过
- [ ] 三种空闲模式（EventCount 版）行为正确
- [ ] shutdown 正确唤醒所有等待线程
- [ ] 性能 ≥ M3 的 3x

### M5: 高级调度
- [ ] 三级优先级 + 饥饿保护
- [ ] 延迟任务正确调度
- [ ] 弹性扩缩容正确
- [ ] TimeWheel 长期运行无 OOB

### M6: 极致性能
- [ ] SBO 类型擦除正确
- [ ] CPU 亲和可配置
- [ ] 单任务延迟 ≤ 0.3μs
- [ ] 峰值吞吐 ≥ 300 万/s
- [ ] 16 核近线性扩展
- [ ] 72h 长稳通过
