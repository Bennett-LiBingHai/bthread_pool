# C++ 线程池项目架构文档

## 1. 项目概述

### 1.1 项目定位

面向现代多核 CPU 架构的高性能 C++20 线程池组件（`bthread_pool`，命名空间 `BThreadPool`）。采用**工作窃取（Work-Stealing）调度模型 + 无锁队列 + OneshotPromise + 缓存友好设计**，消除传统单队列互斥锁线程池的竞争瓶颈，适配高吞吐、低延迟、计算密集型场景。

### 1.2 核心设计

| 设计决策 | 传统方案 | 本项目 |
|----------|----------|--------|
| 任务队列 | 全局 mutex + 单队列 | 全局 MPMC 无锁队列 + 每 worker 三级 SPSC 本地队列 |
| 结果传递 | std::promise (2 次堆分配 + mutex + condvar) | OneshotPromise (1 次堆分配 + futex EventCount) |
| 同步原语 | mutex + condition_variable | EventCount (Linux futex / Windows WaitOnAddress) |
| 类型擦除 | std::function (必然堆分配) | SBO Task (64 字节内联，覆盖大多数 lambda) |
| 统计计数器 | std::atomic（默认 seq_cst） | std::atomic<uint64_t> + relaxed 内存序（仅需近似值） |
| 唤醒策略 | 每次 submit 都 notify | notify_threshold 门控，减少无效 syscall |

### 1.3 适用场景

- **高吞吐后端服务**：网关转发、消息处理、日志异步落盘
- **计算密集型引擎**：图像处理、数值计算、数据压缩、AI 推理
- **实时系统**：游戏引擎、交易系统、工业控制
- **批量处理**：文件转换、数据 ETL、编译调度

---

## 2. 总体架构

### 2.1 分层设计

| 层级 | 职责 | 核心模块 |
|------|------|----------|
| 接口层 | 对外统一 API，模板化任务提交 | `thread_pool.h`（submit / submit_with_priority / submit_delayed / submit_delayed_with_priority / submit_batch） |
| 调度核心层 | 任务分发、工作窃取、弹性扩缩容、三级优先级 | `worker_thread.h`、`thread_pool.cpp`（monitor_loop） |
| 执行层 | 线程生命周期、三级本地队列、空闲策略 | `worker_thread.cpp`、`work_stealing_queue.h` |
| 基础设施层 | 无锁数据结构、时间轮、同步原语 | `mpmc_queue.h`、`event_count.h`、`oneshot_promise.h`、`time_wheel.h`、`task.h` |

### 2.2 核心拓扑

```
                       ┌─────────────────────────┐
                       │     外部任务提交接口      │
                       │  submit / submit_batch   │
                       │  submit_with_priority    │
                       │  submit_delayed          │
                       └───────────┬─────────────┘
                                   │
                       ┌───────────▼─────────────┐
                       │   全局 MPMC 无锁队列     │  多生产者多消费者
                       │   (capacity 可配置)      │  Dmitry Vyukov 算法
                       └───────────┬─────────────┘
                                   │ 批量拉取 (batch_size=64)
           ┌───────────────────────┼───────────────────────┐
           │                       │                       │
┌──────────▼─────────┐  ┌──────────▼─────────┐  ┌──────────▼─────────┐
│ Worker 0           │  │ Worker 1           │  │ Worker N           │
│ ┌─────────────────┐│  │ ┌─────────────────┐│  │ ┌─────────────────┐│
│ │ high_queue_     ││  │ │ high_queue_     ││  │ │ high_queue_     ││
│ │ normal_queue_   ││  │ │ normal_queue_   ││  │ │ normal_queue_   ││
│ │ low_queue_      ││  │ │ low_queue_      ││  │ │ low_queue_      ││
│ └─────────────────┘│  │ └─────────────────┘│  │ └─────────────────┘│
│ Chase-Lev SPSC ×3  │  │ Chase-Lev SPSC ×3  │  │ Chase-Lev SPSC ×3  │
│ 工作窃取调度逻辑    │  │ 工作窃取调度逻辑    │  │ 工作窃取调度逻辑    │
└─────────────────────┘  └─────────────────────┘  └─────────────────────┘
           │                       │                       │
           └───────────────────────┼───────────────────────┘
                                   │
           ┌───────────────────────┼───────────────────────┐
           │                       │                       │
┌──────────▼─────────┐  ┌──────────▼─────────┐  ┌──────────▼─────────┐
│ 时间轮              │  │ 弹性扩缩容监控线程   │  │ EventCount 通知     │
│ (延迟任务调度)       │  │ (monitor_loop)      │  │ (futex 唤醒)       │
└────────────────────┘  └────────────────────┘  └────────────────────┘
```

### 2.3 核心运行流程

**任务提交流程：**
1. `submit()` 创建 OneshotPromise，包装 lambda，分配唯一 task_id
2. Task 通过 `enqueue_global()` 推入全局 MPMC 队列
3. 入队后若 `global_queue_.size() ∈ (0, notify_threshold]`，调用 `event_.notify_one()`
4. 若全局队列满，立即触发 `try_scale_up()` 并退避重试（20 次 × 5ms）

**任务执行流程：**
1. Worker 从本地队列取任务（高优先 → 普通 → 低优，带饥饿防护）
2. 本地队列空时，从全局队列批量拉取（`batch_size=64`）并按优先级分发到三个本地队列
3. 全局队列也为空时，按优先级从其他 worker 窃取（每个优先级最多检查 `steal_max_peers` 个 peer）
4. 取不到任务时进入空闲等待（根据 IdleMode 选不同策略）

**空闲与退出流程：**
- 空闲：LowLatency → 500μs 自旋 → 16 次 yield → 100μs EventCount 阻塞；Balanced → 100μs 自旋 → 1ms EventCount 阻塞；LowPower → 无限期 EventCount 阻塞
- 关闭：先停 TimeWheel，再设 `running_=false` + `drain_on_exit_`（优雅）→ `event_.notify_all()` → join 所有 worker

---

## 3. 核心模块详细设计

### 3.1 任务封装（Task）

**设计目标：** 替代 `std::function`，对小 lambda 零堆分配，对超大可调用对象自动退化为堆分配。

**SBO（Small Buffer Optimization）：**
- 64 字节内联缓冲区（`alignas(max_align_t) char buffer_[64]`）。submit 包装的闭包由 `OneshotPromise`（`shared_ptr` 16B）+ 调用对象 + 参数 + `Model` 虚表指针 8B 组成：常见 lambda（捕获 2 指针 + 1 小值）约 48-64 字节可命中；直接传入 `std::function`（32B）时 `Model` ≈ 56 字节也能命中（48B 缓冲区下会溢出到堆）
- Concept/Model 类型擦除模式：`Concept` 为抽象接口（`invoke()` + `move_to()`），`Model<F>` 为具体实现
- `is_sbo_` 布尔标志（非 `ptr_ == buffer_` 指针比较）决定析构行为：移动后 source 的 `is_sbo_` 保持原值，避免析构时对已移走 buffer 调用 `operator delete`

```cpp
// 构造时编译期分支，零运行时开销
if constexpr (sizeof(Model<F>) <= SBO_SIZE && alignof(Model<F>) <= alignof(max_align_t)) {
    ptr_ = ::new(buffer_) Model<F>(std::forward<F>(callable));  // SBO：就地构造
    is_sbo_ = true;
} else {
    ptr_ = new Model<F>(std::forward<F>(callable));              // 超 SBO：堆分配
    is_sbo_ = false;
}
```

**元数据：** 每个 Task 携带 `task_id_`（全局唯一）、`priority_`（High/Normal/Low），延迟调度由 TimeWheel 负责，Task 自身不携带 execute_time。

### 3.2 任务队列

#### 3.2.1 本地工作窃取队列（WorkStealingQueue）

- **类型：** Chase-Lev 无锁 SPSC 双端队列
- **Owner 操作（tail 端）：** `push()` 尾插、`pop()` 尾出（LIFO），纯 relaxation 内存序，零竞争
- **Thief 操作（head 端）：** `steal()` 头出（FIFO），多 thief 通过 CAS 竞争，acquire/release 内存序
- **容量：** `capacity_ - 1` 有效槽位，预留 1 槽防止 push/steal 绕回竞争（`tail_ == head_ + capacity_` 时映射同槽，对多字 Task 的并发读写会破坏 vtable）
- **索引：** head/tail 单调递增永不回退，通过 `& mask_` 映射到环形 buffer
- **伪共享防护：** head_ 和 tail_ 分别 `alignas(64)` 缓存行对齐

#### 3.2.2 全局提交队列（MPMCQueue）

- **类型：** 多生产者多消费者有界无锁队列，基于 Dmitry Vyukov 算法
- **核心机制：** 每个 Slot 带一个单调递增的 `sequence` 原子，同时充当"槽位所有权标记"、"数据就绪标志"和"ABA 防护"三重角色
- **容量：** 向上取整到 2 的幂，通过 `mask_ = capacity_ - 1` 快速取模
- **伪共享防护：** 每个 Slot `alignas(64)`，head_ 和 tail_ 分别 `alignas(64)`
- **批量出队：** `dequeue_batch(max_count)` 循环调用 `dequeue()`，摊销 CAS 开销

### 3.3 工作线程（WorkerThread）

#### 3.3.1 线程生命周期

- **创建：** ThreadPool 构造时创建核心线程（worker_id 从 1 开始），`workers_` 预分配 `max_threads` 容量防止后续扩容时 vector 重分配导致 `worker_ptrs_` 裸指针失效
- **扩容：** `add_worker()` 优先复用已停止的 worker 槽位（调用 `start()` 重启），无可用槽位时才创建新实例
- **缩容：** `try_scale_down()` 只针对非核心、当前未在执行且 `idle_duration() ≥ idle_timeout` 的活跃线程，通过 `stop_one_worker(worker, true)` 依次设 `drain_on_exit_` → `request_stop()` → `event_.notify_all()` → `join()`，不从 vector 中移除，保留槽位供后续扩容复用
- **优雅停止：** 先设 `drain_on_exit_` → 再设 `running_=false` → `event_.notify_all()` → join。Worker 退出循环后清空本地三个队列中的剩余任务

#### 3.3.2 三级空闲策略

| 模式 | 第一阶段 | 第二阶段 | 第三阶段 |
|------|----------|----------|----------|
| **LowLatency** | 自旋 500μs（`_mm_pause()` / `yield`） | yield 16 次 | EventCount 阻塞 100μs |
| **Balanced**（默认） | 自旋 100μs | — | EventCount 阻塞 1ms |
| **LowPower** | — | — | EventCount 无限期阻塞 |

#### 3.3.3 线程命名

通过 `pthread_setname_np` 设置线程名：worker → `tp_wN`，monitor → `tp_mon`，TimeWheel tick → `tp_tw`，方便 `gdb`/`htop` 调试。

### 3.4 调度核心

#### 3.4.1 取任务顺序（fetch_task）

```
1. 高优饥饿防护：每 STARVATION_INTERVAL(10) 次高优后，强制检查普通队列
2. 低优饥饿防护：每 LOW_STARVATION_INTERVAL(15) 次高优+普通后，强制检查低优队列
3. 高优队列 pop
4. 普通队列 pop
5. 低优队列 pop
6. 全局队列批量拉取 (batch_size=64)，按优先级分发到三个本地队列，再 pop
7. 按优先级窃取 (steal_by_priority)
```

#### 3.4.2 工作窃取（steal_by_priority）

- **窃取顺序：** 高优 → 普通 → 低优，任一优先级成功即返回
- **范围限制：** 按高→普通→低顺序，每个优先级最多检查 `steal_max_peers`（默认 5）个 peer，避免遍历所有 worker 的 CAS 开销
- **时间局部性：** `steal_round_` 记录上次窃取位置，下一轮从此 +1 开始，利用热点 peer
- **窃取粒度：** 每次窃取 1 个任务（而非批量），减少任务迁移开销

#### 3.4.3 弹性扩缩容

- **扩容触发：** 全局队列利用率 ≥ 75%（`used * 4 >= total * 3`），且活跃线程数未达上限，且冷却已过（默认 5s）
- **缩容触发：** 非核心线程空闲超过 `idle_timeout`（默认 30s），按索引顺序逐个缩容
- **主动扩容：** `enqueue_global()` 入队失败时不等监控周期，立即触发 `try_scale_up()` 并退避重试（20 次 × 5ms = 100ms）
- **防震荡：** 冷却窗口 `scale_cooldown`（默认 5s），监控线程以 `cooldown/5` 粒度分 5 段 sleep，及时响应 shutdown

#### 3.4.4 通知优化

- `notify_threshold`（默认 4）：仅在入队后 `global_queue_.size() ∈ (0, threshold]` 时 `notify_one()`。队列已有积压时 worker 必然在忙，无需 syscall
- 时间轮到期回调把任务推入全局队列后也会调用 `event_.notify_one()`
- 极偶尔漏唤醒最多让 worker 多等一个 EventCount timeout（100μs~1ms），远小于 syscall 开销

### 3.5 生命周期管理

1. **shutdown()（优雅关闭）：**
   - 停止 TimeWheel → 拒绝新提交（`running_=false`）→ 设所有 worker `drain_on_exit_` → `request_stop()` → `event_.notify_all()` → join 所有 worker → join 监控线程
   - Worker 退出循环后 drain 本地三个队列中的剩余任务
   - 先停 TimeWheel 再停 worker：防止延迟任务到期后入队到已停止的全局队列

2. **shutdown_now()（立即关闭）：**
   - 立即停止 TimeWheel（丢弃未到期任务）→ 拒绝新提交 → `request_stop()`（不设 drain）→ `event_.notify_all()` → join → join 监控线程

3. **析构函数兜底：** 若 running_ 仍为 true，自动调用 `shutdown()`

### 3.6 结果传递（OneshotPromise）

**设计目标：** 替代 `std::promise`/`std::future`，减少堆分配和同步开销。

| 对比项 | std::promise | OneshotPromise |
|--------|-------------|----------------|
| 堆分配次数 | 2（promise + shared_state） | 1（make_shared） |
| 同步原语 | mutex + condition_variable | EventCount (futex) |
| set_value 同步 | 内部 mutex 自动序列化 | 无锁（worker 独占 promise） |
| wait 快速路径 | 始终走 mutex → condvar | ready_ 已置位时直接返回，零 syscall |

**SharedState::wait() 快速路径：**
```cpp
void wait() {
    if (ready_.load(std::memory_order_acquire)) return;  // 已就绪：零开销
    uint32_t gen = event_.prepare_wait();
    if (!ready_.load(std::memory_order_acquire))          // 双检
        event_.wait(gen);
}
```
大部分场景 `future.get()` 在任务完成后才调用（worker 已 `set_value()`），快速路径命中率接近 100%。

**void 全特化：** `SharedState<void>` 省略 `value_storage_`，`OneshotFuture<void>::get()` 返回 void。C++ 模板对 `R=void` 展开 `R result = ...` 不合法，必须全特化（不能靠 `if constexpr`）。

### 3.7 同步原语（EventCount）

**核心原理：** 单调递增的代数计数器。

- `prepare_wait()` 捕获当前代数
- `wait(gen)` 仅在代数未变时阻塞
- `notify_one/all` 递增代数并唤醒

**避免传统 condvar 的 lost wakeup：** 生产者和消费者通过代数变化通信，不依赖 notify 是否恰好命中等待者。

**平台实现：**
- Linux: `FUTEX_WAIT_PRIVATE` / `FUTEX_WAKE_PRIVATE`（无内核 VMA 共享检查开销）
- Windows: `WaitOnAddress` / `WakeByAddressSingle`
- 其他: `condition_variable + mutex` 兜底

`alignas(64)` 在 `count_` 上防止与相邻数据 false sharing。

### 3.8 延迟任务（TimeWheel）

- **类型：** 单层级时间轮，每个 ThreadPool 实例独立持有
- **到期回调：** 任务到期后通过 `TaskSink` 回调推入全局队列，tick 线程不直接执行任务（避免持锁执行导致死锁或延迟放大）
- **配置：** 槽数 `time_wheel_slots`（默认 60），每槽 `time_wheel_tick_ms`（默认 100ms），最大延迟窗口 = 6s
- **生命周期：** `stop()` flush 所有剩余槽位任务（即使未到期），`stop_now()` 丢弃未到期任务

### 3.9 监控统计

统计计数器使用 `std::atomic<uint64_t>`，所有更新走 `fetch_add(..., std::memory_order_relaxed)`、读取走 `load(std::memory_order_relaxed)`。这些值仅需近似准确，放松内存序可在不牺牲正确性的前提下降低同步代价。`get_stats()` 在 `workers_mtx_` 保护下遍历 worker 列表统计 `active_workers`（当前正在运行的）与 `total_workers`（所有已创建的，含已停止的）。

`next_task_id_` 同样使用 relaxed 递增：原子性保证全局唯一 task id，单调性由 `fetch_add` 保证。

```cpp
struct ThreadPoolStats {
    uint64_t total_submitted;         // 已提交任务总数
    uint64_t total_completed;         // 已完成任务总数
    uint64_t total_rejected;          // 被拒绝的任务总数
    uint64_t steal_success_count;     // 工作窃取成功次数
    uint64_t steal_fail_count;        // 工作窃取失败次数
    uint64_t global_queue_size;       // 全局队列当前任务数
    uint64_t active_workers;          // 当前活跃工作线程数
    uint64_t total_workers;           // 工作线程总数（含已停止）
    uint64_t total_batch_submissions; // submit_batch 调用次数
    uint64_t total_notifications;     // notify_one 实际调用次数
};
```

---

## 4. 关键技术实现

### 4.1 无锁队列与内存序

- 严格区分内存序：本地单线程操作 `memory_order_relaxed`；跨线程可见性 `acquire`/`release`；队列 sequence CAS `acq_rel`
- ABA 防护：MPMCQueue 的 sequence 单调递增，WorkStealingQueue 的 head/tail 单调递增永不回退，配合 `capacity_ - 1` 阈值消除绕回竞争

### 4.2 缓存友好优化

1. **伪共享消除：** 所有高频读写的原子变量（队列 head/tail、EventCount count_、MPMC Slot sequence）均 `alignas(64)` 缓存行对齐
2. **数据局部性：** 本地队列 LIFO 优先执行最近入队的任务，CPU L1/L2 缓存热度最高
3. **冷热分离：** SharedState 中 `ready_` 在 `wait()` 快速路径中被频繁访问，与 `event_`（冷数据，仅在阻塞时访问）分属不同 cache line

### 4.3 统计计数器

统计计数器统一使用 `std::atomic<uint64_t>` + `memory_order_relaxed` 累加。`relaxed` 保证原子性（无数据竞争、不丢更新计数）但不强制内存序，是统计类计数器的标准写法。只有 `next_task_id_` 的单调唯一性语义对值有要求，同样用 relaxed 递增即可满足。

### 4.4 enqueue_task 无锁化

通过 `thread_local WorkerThread*` 实现 O(1) 无锁 worker 查找：
```cpp
void ThreadPool::enqueue_task(Task task) {
    auto* worker = WorkerThread::current_worker();  // TLS，零开销
    if (worker && worker->is_running() && worker->push_task(task))
        return;  // 入本地队列成功
    global_queue_.enqueue(std::move(task));  // 回退全局队列
}
```
Worker 在 `run_loop()` 入口设置 `tls_current_worker_ = this`，退出时清空。无需锁 `workers_mtx_`。

### 4.5 异常安全保障

- 每个 Task 执行外层包裹 try-catch（在 `submit()` 的 lambda 中），异常写入 `OneshotPromise::set_exception()`，不终止 worker 线程；`Task::operator()` 自身还有 catch-all 作为最后防线（打印到 `std::cerr` 并吞掉异常）
- 队列操作、线程创建等关键节点设置异常兜底，构造失败时已分配资源完整释放
- 析构函数保证不抛出异常

---

## 5. 对外接口

### 5.1 配置参数

```cpp
struct ThreadPoolConfig {
    size_t core_threads = std::max(1u, std::thread::hardware_concurrency() - 1);
    size_t max_threads = 0;                       // 0 表示与 core_threads 相同（构造时自动填充）
    size_t queue_capacity = 1024;                 // 全局队列容量
    size_t local_queue_capacity = 256;            // 本地队列容量
    size_t batch_size = 64;                       // 批量拉取任务数，须 ≤ local_queue_capacity/2
    bool enable_work_stealing = true;             // 是否启用工作窃取
    IdleMode idle_mode = IdleMode::Balanced;      // 空闲策略
    size_t time_wheel_slots = 60;                 // 时间轮槽数
    size_t time_wheel_tick_ms = 100;              // 时间轮每槽毫秒数
    std::chrono::milliseconds scale_cooldown = std::chrono::seconds(5);   // 扩缩容冷却时间
    std::chrono::milliseconds idle_timeout = std::chrono::seconds(30);    // 非核心线程空闲超时
    size_t notify_threshold = 4;                  // 通知阈值
    size_t steal_max_peers = 5;                   // 每次窃取每个优先级最多检查 peer 数
};
```

构造时会校验配置，非法配置抛 `InvalidConfig`（不做静默修正）：各容量/阈值/时间参数必须 > 0，`max_threads ≥ core_threads`，`batch_size ∈ (0, local_queue_capacity/2]`。

### 5.2 核心 API

```cpp
class ThreadPool {
public:
    explicit ThreadPool(const ThreadPoolConfig& config);
    ~ThreadPool();

    // 提交任务，返回 OneshotFuture（非 std::future）
    template <typename F, typename... Args>
    [[nodiscard]] auto submit(F&& func, Args&&... args)
        -> OneshotFuture<std::invoke_result_t<F, Args...>>;

    // 提交带优先级的任务
    template <typename F, typename... Args>
    [[nodiscard]] auto submit_with_priority(Priority priority, F&& func, Args&&... args)
        -> OneshotFuture<std::invoke_result_t<F, Args...>>;

    // 提交延迟任务
    template <typename F, typename... Args>
    [[nodiscard]] auto submit_delayed(std::chrono::milliseconds delay,
                                      F&& func, Args&&... args)
        -> OneshotFuture<std::invoke_result_t<F, Args...>>;

    // 提交带优先级的延迟任务
    template <typename F, typename... Args>
    [[nodiscard]] auto submit_delayed_with_priority(std::chrono::milliseconds delay,
                                                    Priority priority, F&& func, Args&&... args)
        -> OneshotFuture<std::invoke_result_t<F, Args...>>;

    // 批量提交（fire-and-forget，不返回 future）
    template <typename Iterator>
    void submit_batch(Iterator first, Iterator last);

    // 生命周期
    void shutdown();
    void shutdown_now();
    bool is_running() const noexcept;

    // 统计
    ThreadPoolStats get_stats() const;

    // 禁止复制/移动
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;
    ThreadPool(ThreadPool&&) = delete;
    ThreadPool& operator=(ThreadPool&&) = delete;
};
```

异常层次（均在 `BThreadPool` 命名空间，基类 `Exception : std::runtime_error`，调用方一个 catch 可兜住全部）：

| 异常 | 触发条件 |
|------|----------|
| `QueueFull` | 全局队列已满，重试约 100ms 后仍无法入队（背压信号，可稍后重试） |
| `NotRunning` | 线程池已停止，不再接受新任务 |
| `InvalidConfig` | 构造参数校验失败 |

任务本身抛出的异常由 `submit` 的包装 lambda 捕获并写入 `OneshotPromise::set_exception()`，在 `OneshotFuture::get()` 时重新抛出。

### 5.3 使用示例

库通过 `find_package` 引入，目标是命名空间名 `bthread_pool::bthread_pool`：

```cmake
find_package(bthread_pool REQUIRED)
target_link_libraries(your_target PRIVATE bthread_pool::bthread_pool)
```

头文件装在 `<prefix>/include/bthread_pool/` 下，因此包含写法带目录前缀；
所有公开类型都在 `BThreadPool` 命名空间内。

```cpp
#include "bthread_pool/thread_pool.h"

using namespace BThreadPool;

int main() {
    ThreadPoolConfig cfg;
    cfg.core_threads = 4;
    ThreadPool pool(cfg);

    // 带返回值的任务 — OneshotFuture
    auto fut = pool.submit([](int a, int b) { return a + b; }, 10, 20);
    int result = fut.get();  // 30

    // 优先级任务
    pool.submit_with_priority(Priority::High, []{ /* 紧急任务 */ });

    // 批量提交 — 不返回 future，多次入队共享一次 notify
    std::vector<std::function<void()>> tasks;
    for (int i = 0; i < 1000; ++i)
        tasks.push_back([i]{ process(i); });
    pool.submit_batch(tasks.begin(), tasks.end());

    // 延迟任务
    pool.submit_delayed(std::chrono::seconds(1), []{ /* 1s 后执行 */ });

    // 查看统计
    auto stats = pool.get_stats();
    printf("completed: %lu / %lu\n", stats.total_completed, stats.total_submitted);

    pool.shutdown();
}
```

---

## 6. 性能设计

### 6.1 优化收益

| 优化项 | 机制 | 典型场景收益 |
|--------|------|-------------|
| 工作窃取 + 本地无锁队列 | Chase-Lev SPSC，LIFO 缓存热度 | 短任务吞吐提升 3-8 倍 |
| OneshotPromise | 1 次堆分配 + futex，vs std::promise 2 次 + mutex+condvar | 单线程提交 +45% 吞吐（1.3M→1.9M ops/s） |
| SBO 任务封装 | 64 字节内联，lambda 零堆分配 | 单任务调度开销降低 40-60% |
| 缓存行对齐 | head_/tail_/count_ 各占独立 cache line | 多核并发性能提升 30-100% |
| 统计计数器 | `std::atomic` + relaxed 累加 | 多 worker 并发统计不丢更新，且避免 seq_cst 的额外开销 |
| notify_threshold 门控 | 队列非空时不 notify，减少无效 syscall | 高负载下 syscall 减少 90%+ |
| steal_max_peers 限制 | 每个优先级最多查 5 个 peer，非全部遍历 | 窃取尝试 CAS 开销降低 60%+ |
| 批量拉取 (batch_size=64) | 一次从全局队列取多个，摊销 MPMC CAS | 全局队列操作次数减少 ~98% |

### 6.2 实测基准

测试环境：Intel i7-13700 (16C/24T)，Linux x86_64，GCC 13，空任务（纯调度开销）。

| 指标 | 本线程池 | 说明 |
|------|----------|------|
| 单线程提交吞吐 | ~1.9M ops/s | OneshotPromise 单生产者 |
| 4 worker 并发吞吐 | ~2.8M ops/s | 多 worker 并行消费 |
| 4 worker 独立工作 (Data0B) | ~4.8M ops/s | 无可共享状态竞争 |
| 单任务调度延迟 | ~0.3μs | submit → worker 开始执行 |
| 空转 CPU 占用 | < 1%（Balanced 模式） | EventCount 阻塞时零 CPU |

> **注意：** 多 worker 共享计数器场景（如 EmptyTask benchmark）的吞吐受限于 counter 自身的 cache line 弹跳（~100 cycle/bounce），这是 benchmark 测量本身的瓶颈，非线程池调度瓶颈。Data0B（独立工作，无可共享状态）benchmark 展示了真实的无竞争吞吐。

---

## 7. 工程化

### 7.1 目录结构

```
bthread_pool/
├── include/
│   └── bthread_pool/            # 对外头文件一律带此目录前缀
│       ├── thread_pool.h        # 主接口头文件（submit 模板）
│       ├── thread_pool_config.h # 配置结构体
│       ├── thread_pool_stats.h  # 统计信息结构体
│       ├── exception.h          # 异常层次（Exception / QueueFull / NotRunning / InvalidConfig）
│       ├── task.h               # SBO 类型擦除 Task
│       ├── oneshot_promise.h    # OneshotPromise / OneshotFuture
│       ├── worker_thread.h      # 工作线程
│       ├── work_stealing_queue.h # Chase-Lev SPSC 本地队列
│       ├── mpmc_queue.h         # Dmitry Vyukov MPMC 全局队列
│       ├── event_count.h        # EventCount (futex) 同步原语
│       ├── time_wheel.h         # 单层级时间轮
│       ├── cpu_relax.h          # 平台自旋提示
│       ├── priority.h           # Priority 枚举 (High/Normal/Low)
│       └── idle_mode.h          # IdleMode 枚举 (LowLatency/Balanced/LowPower)
├── src/
│   ├── thread_pool.cpp
│   ├── worker_thread.cpp
│   ├── task.cpp
│   ├── work_stealing_queue.cpp
│   ├── mpmc_queue.cpp
│   ├── time_wheel.cpp
│   └── event_count.cpp          # 平台后端：futex / WaitOnAddress / CV 兜底
├── test/
│   ├── task_test.cpp
│   ├── mpmc_queue_test.cpp
│   ├── work_stealing_queue_test.cpp
│   ├── event_count_test.cpp
│   ├── time_wheel_test.cpp
│   ├── thread_pool_test.cpp     # ThreadPool 集成测试
│   └── thread_pool_benchmark.cpp # 性能基准测试（手写，无第三方框架）
├── cmake/
│   ├── bthread_poolConfig.cmake.in # find_package 包配置模板
│   └── cmake_uninstall.cmake.in    # uninstall 目标模板
├── docs/
│   ├── system-design.md         # 本架构文档
│   └── milestones.md
├── README.md
├── .github/workflows/ci.yml
├── .clang-format / .clang-tidy / .pre-commit-config.yaml
└── CMakeLists.txt
```

### 7.2 构建与依赖

- **构建系统：** CMake 3.20+
- **语言标准：** C++20
- **依赖：** 纯标准库 + Linux `pthread` / Windows `synchapi`，零第三方库
- **测试依赖：** Google Test（性能基准测试为手写，不依赖 Google Benchmark）
- **构建模式：** Debug / Release / RelWithDebInfo
- **对外集成：** `find_package(bthread_pool)` + `bthread_pool::bthread_pool`，或 `add_subdirectory`

### 7.3 平台兼容性

| 平台 | 同步原语 | 编译器 |
|------|----------|--------|
| Linux x86_64 | futex (FUTEX_WAIT_PRIVATE) | GCC 13 / Clang 18（CI 验证） |
| Linux ARM64 | futex | 同上（代码路径相同，未在 CI 覆盖） |
| Windows x86_64 | WaitOnAddress | MSVC 2019+（未在 CI 覆盖） |
| macOS / 其他 | condition_variable 兜底 | Clang（未在 CI 覆盖） |

`_mm_pause()` / `yield` 指令在编译期做平台适配，不支持的平台自动降级为空操作。

---

## 8. 测试方案

### 8.1 单元测试

使用 Google Test，按模块分文件：Task（SBO 构造/移动/调用/优先级）、WorkStealingQueue（push/pop/steal/容量边界）、MPMCQueue（多生产者/多消费者/批量出队）、EventCount（prepare_wait/wait/notify/超时）、TimeWheel（槽位计算/到期回调/stop 与 stop_now）、ThreadPool 集成测试（submit/get、异常传播、submit_batch、submit_with_priority、submit_delayed、shutdown/shutdown_now、弹性扩缩容、统计）。OneshotPromise 通过 ThreadPool 集成测试间接覆盖。

### 8.2 性能基准

测试维度：单线程提交吞吐、多 worker 扩展性、不同任务粒度、工作窃取效率、批量提交吞吐。使用手写基准程序 `bench_thread_pool`（不依赖 Google Benchmark），版本迭代做性能回归对比。

### 8.3 持续集成与稳定性

- GitHub Actions：pre-commit 文本/格式检查；GCC 13 与 Clang 18 × Debug/Release 编译与单测；
  单独的 TSan、ASan、UBSan job；clang-tidy 静态分析（warnings-as-errors）
- 内存检测：ASan/UBSan 零错误、TSan 零数据竞争为准入标准
- 长稳测试：持续高并发提交，验证无内存泄漏、无死锁、无数据错乱

---

## 9. 风险与注意事项

1. **任务阻塞风险：** 任务中存在长时间 IO 或锁等待会占用工作线程。IO 密集型场景建议配合异步 IO 或协程使用。
2. **任务粒度：** 任务执行时间小于调度开销（~0.3μs）时，线程池反而降低性能。建议合并超细粒度任务。
3. **死锁风险：** 线程池内任务互相等待 future 结果且线程数不足时会死锁。避免在池内任务中同步等待同池任务的结果。
4. **伪共享：** 新增原子变量时必须做缓存行对齐（`alignas(64)`），否则可能引入隐性性能损耗。
5. **shared_ptr 跨线程销毁：** OneshotPromise 的 `SharedState` 由 lambda 和 OneshotFuture 各持一个 `shared_ptr`，任意线程上最后释放的引用触发析构。析构函数中访问 `ready_` 使用 `acquire` 确保可见性。

---

## 10. 扩展规划

1. **C++20 协程支持：** 增加 `co_await` 友好的任务提交接口
2. **任务依赖编排：** 支持 DAG 依赖图，按依赖顺序调度
3. **CPU 亲和性：** 按核心 ID 绑定工作线程，避免跨核迁移导致的缓存失效（当前分析 ROI 较低，暂缓）
4. **NUMA 感知：** 同 NUMA 节点内线程优先处理同节点分配的任务
5. **GPU 异构调度：** 统一调度 CPU 与 GPU 算力
