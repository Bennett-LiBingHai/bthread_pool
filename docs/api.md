# bthread_pool 接口文档

命名空间：`BThreadPool`
公开头文件目录：`include/bthread_pool/`
C++ 标准：C++20

```cpp
#include "bthread_pool/thread_pool.h"
using namespace BThreadPool;
```

---

## 1. ThreadPool

[`thread_pool.h`](../include/bthread_pool/thread_pool.h)

### 1.1 构造与生命周期

```cpp
explicit ThreadPool(const ThreadPoolConfig& config);
~ThreadPool();
```

- 构造时创建工作线程、时间轮线程、弹性扩缩监控线程并立即启动。
- 禁止复制与移动。
- 析构时若仍处于运行状态，会自动调用 `shutdown()`。
- 配置非法时抛出 `InvalidConfig`。

### 1.2 任务提交

#### `submit`

```cpp
template <typename F, typename... Args>
[[nodiscard]] auto submit(F&& func, Args&&... args)
    -> OneshotFuture<std::invoke_result_t<F, Args...>>;
```

提交任务并返回 `OneshotFuture<R>`，`R = std::invoke_result_t<F, Args...>`（可为 `void`）。调用方通过 `get()` 阻塞获取结果；任务内抛出的异常在 `get()` 时重抛。

- `func` 可以是任意可调用对象（lambda、函数指针、`std::function` 等），`args...` 可为空。
- `func` 与 `args` 被 move 进闭包；左值会按值拷贝，建议对重量级对象使用 `std::move`。
- 任务进入 SBO 缓冲区（64 字节）时零额外堆分配；超出则回退为一次堆分配。`OneshotPromise` 自身固定 1 次堆分配。
- `[[nodiscard]]`：返回值必须被使用（可丢弃，但会警告）。
- 抛出：`NotRunning`（池未运行）、`QueueFull`（队列满且退避重试后仍失败）。

#### `submit_with_priority`

```cpp
template <typename F, typename... Args>
[[nodiscard]] auto submit_with_priority(Priority priority, F&& func, Args&&... args)
    -> OneshotFuture<std::invoke_result_t<F, Args...>>;
```

与 `submit` 相同，但按 `Priority` 调度：worker 优先执行 `High` → `Normal` → `Low`，带防饥饿轮转。

#### `submit_delayed`

```cpp
template <typename F, typename... Args>
[[nodiscard]] auto submit_delayed(std::chrono::milliseconds delay, F&& func, Args&&... args)
    -> OneshotFuture<std::invoke_result_t<F, Args...>>;
```

延迟提交：任务经时间轮在到期后推入全局队列，优先级固定为 `Normal`（如需指定优先级用 `submit_delayed_with_priority`）。

- 精度为 `time_wheel_tick_ms`（默认 100ms），延迟不足 1 tick 按 1 tick 处理。
- **有效范围**：时间轮窗口 = `time_wheel_slots × time_wheel_tick_ms`（默认 60 × 100ms = 6s）；超过窗口的延迟按槽位数取模，会提前触发。
- 抛出：`NotRunning`。时间轮入队不受 `QueueFull` 约束（到期入全局队列时若满则被丢弃）。

#### `submit_delayed_with_priority`

```cpp
template <typename F, typename... Args>
[[nodiscard]] auto submit_delayed_with_priority(std::chrono::milliseconds delay,
                                                Priority priority,
                                                F&& func, Args&&... args)
    -> OneshotFuture<std::invoke_result_t<F, Args...>>;
```

延迟提交并指定优先级：任务在时间轮到期后以 `priority` 进入调度队列，由 worker 按三级优先级调度。时间轮精度、有效范围及异常语义同 `submit_delayed`。

#### `submit_batch`

```cpp
template <typename Iterator>
void submit_batch(Iterator first, Iterator last);
```

批量提交 fire-and-forget 任务（无 future / promise，避免结果状态分配）。

- 迭代器区间 `[first, last)`，解引用必须得到 `void()` 可调用对象（编译期 `static_assert` 校验）。
- 所有任务入队后共享一次 `notify`，显著降低大批量提交的唤醒开销。
- 抛出：`NotRunning`；若中途队列满抛 `QueueFull`，此前已入队的任务仍会执行，`total_submitted` 只计入已成功入队的部分。

### 1.3 关闭与查询

| 接口 | 说明 |
| --- | --- |
| `void shutdown()` | 优雅关闭：停止时间轮与监控线程，等待所有已提交任务完成 |
| `void shutdown_now()` | 立即关闭：丢弃未执行任务（含时间轮中未到期任务），强制停止 worker |
| `bool is_running() const noexcept` | 线程池是否处于运行状态 |
| `ThreadPoolStats get_stats() const` | 获取统计快照（见第 4 节） |

### 1.4 低层接口

```cpp
void enqueue_task(Task task);
```

供 `WorkerThread` 内部使用：将任务推入当前 worker 的本地队列，非 worker 线程调用时入全局队列。

---

## 2. OneshotFuture / OneshotPromise

[`oneshot_promise.h`](../include/bthread_pool/oneshot_promise.h)

一次性（single-shot）结果传递原语，替代 `std::promise` / `std::future`：1 次堆分配（`make_shared<SharedState<R>>`）+ `EventCount` 无锁同步。

### 2.1 OneshotFuture\<R\>

由 `submit` 系列返回，**仅可移动，不可复制**（不支持多消费者）。

| 接口 | 说明 |
| --- | --- |
| `R get()` | 阻塞直到结果就绪，取走值或重抛异常；调用后 future 失效 |
| `void wait()` | 阻塞直到结果就绪（不取走结果） |
| `bool is_ready() const noexcept` | 结果是否已就绪 |
| `bool valid() const noexcept` | 是否持有共享状态（`get()` 后为 `false`） |

- `get()` 只能调用一次，之后 `state_` 被释放；重复 `get()` 属于未定义行为。
- `get()` 若任务异常则重抛原异常；`R == void` 时有全特化，`get()` 返回 `void`。
- 快速路径：结果已就绪时只做一次 acquire 原子读，不触碰 `EventCount` 所在 cache line。

### 2.2 OneshotPromise\<R\>

| 接口 | 说明 |
| --- | --- |
| `OneshotFuture<R> get_future()` | 获得关联的 future（共享同一 `SharedState`） |
| `void set_value(R&&)` / `void set_value(const R&)` | 设置结果并唤醒等待者；`R == void` 时为无参 `set_value()` |
| `void set_exception(std::exception_ptr)` | 设置异常并唤醒等待者 |

- 必须且只能完成一次（`set_value` 或 `set_exception` 二选一）；不提供重复设置检测。
- 构造即分配共享状态，即使从不 `get()` 也无法省掉这次分配。

---

## 3. 配置与统计

### 3.1 ThreadPoolConfig

[`thread_pool_config.h`](../include/bthread_pool/thread_pool_config.h)

| 字段 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `core_threads` | `size_t` | `max(1, hardware_concurrency - 1)` | 核心线程数；必须 > 0 |
| `max_threads` | `size_t` | `0` | 弹性扩容上限；0 表示等于 `core_threads`，须 ≥ `core_threads` |
| `queue_capacity` | `size_t` | `1024` | 全局 MPMC 队列容量；> 0 |
| `local_queue_capacity` | `size_t` | `256` | 每 worker 本地队列容量；> 0 |
| `batch_size` | `size_t` | `64` | 每次从全局队列批量拉取数；须在 `(0, local_queue_capacity/2]` |
| `enable_work_stealing` | `bool` | `true` | 是否启用工作窃取 |
| `idle_mode` | `IdleMode` | `Balanced` | 空闲策略 |
| `time_wheel_slots` | `size_t` | `60` | 时间轮槽数；> 0 |
| `time_wheel_tick_ms` | `size_t` | `100` | 每槽毫秒数；> 0 |
| `scale_cooldown` | `milliseconds` | `5s` | 扩缩容冷却时间；> 0ms |
| `idle_timeout` | `milliseconds` | `30s` | 非核心线程空闲缩容超时；> 0ms |
| `notify_threshold` | `size_t` | `4` | 入队后全局队列大小 ≤ 此值才 `notify_one`；> 0 |
| `steal_max_peers` | `size_t` | `5` | 每次窃取最多检查的 peer 数；> 0 |

任一约束不满足时构造抛出 `InvalidConfig`。

### 3.2 ThreadPoolStats

[`thread_pool_stats.h`](../include/bthread_pool/thread_pool_stats.h)

| 字段 | 说明 |
| --- | --- |
| `total_submitted` | 已提交任务总数 |
| `total_completed` | 已完成任务总数 |
| `total_rejected` | 被拒绝（队列满）的任务总数 |
| `steal_success_count` / `steal_fail_count` | 工作窃取成功/失败次数 |
| `global_queue_size` | 全局队列当前任务数 |
| `active_workers` | 当前工作线程数（含空闲等待） |
| `total_workers` | 已创建的工作线程总数（含已停止） |
| `total_batch_submissions` | `submit_batch` 调用次数 |
| `total_notifications` | `notify_one` 实际调用次数 |

统计字段用 relaxed 原子累加，只保证近似值。

---

## 4. 异常层次

[`exception.h`](../include/bthread_pool/exception.h)

```
std::runtime_error
└── BThreadPool::Exception
    ├── QueueFull        // 队列满（背压信号，可稍后重试）
    ├── NotRunning       // 线程池已停止，重试无意义
    └── InvalidConfig    // 构造参数非法（what() 带具体原因）
```

库内所有异常均派生自 `BThreadPool::Exception`，调用方可用一个 `catch (const Exception&)` 兜底。任务内抛出的任意异常通过 `OneshotFuture::get()` 原样重抛，不影响 worker 线程。

---

## 5. 枚举

| 枚举 | 值 | 说明 |
| --- | --- | --- |
| `Priority` | `High` / `Normal` / `Low` | 任务优先级，默认 `Normal` |
| `IdleMode` | `Balanced` | 短时自旋 → 阻塞等待（默认） |
| | `LowLatency` | 忙等自旋 500µs → yield → 阻塞等待 |
| | `LowPower` | 直接阻塞等待，CPU 占用最低 |

---

## 6. 底层组件接口

### 6.1 EventCount

[`event_count.h`](../include/bthread_pool/event_count.h)

基于单调递增代数计数器的等待/唤醒原语。Linux 使用 futex，Windows 使用 `WaitOnAddress`，其他平台降级为 `condition_variable + mutex`。不可复制/移动。

| 接口 | 说明 |
| --- | --- |
| `uint32_t prepare_wait() const noexcept` | 捕获当前代数，供后续 `wait` 比对 |
| `void wait(uint32_t expected) noexcept` | 阻塞直到代数变化 |
| `bool wait_for(uint32_t expected, microseconds timeout) noexcept` | 阻塞直到代数变化或超时；返回 `true` 表示代数已变 |
| `void notify_one() noexcept` | 代数 +1 并唤醒一个等待者 |
| `void notify_all() noexcept` | 代数 +1 并唤醒所有等待者 |

典型用法：先 `prepare_wait()` 取得 `gen`，检查条件，若条件不满足再 `wait(gen)`；生产者修改条件后调用 `notify`。

### 6.2 Task

[`task.h`](../include/bthread_pool/task.h)

SBO 类型擦除容器，替代 `std::function`。仅可移动。

- 内联缓冲区 `SBO_SIZE = 64` 字节；`sizeof(Model<F>) ≤ 64` 且对齐兼容时就地构造（零堆分配），否则堆分配。
- 携带 `task_id_`（全局唯一）与 `priority_`，延迟调度由 `TimeWheel` 负责，`Task` 自身不携带执行时间。

| 接口 | 说明 |
| --- | --- |
| `template<class F> Task(uint64_t id, F&& callable, Priority = Normal)` | 构造任务 |
| `void operator()()` | 执行任务（内部捕获异常，不向外传播） |
| `Priority get_priority() const noexcept` | 获取优先级 |
| `uint64_t get_id() const noexcept` | 获取任务 ID |

---

## 7. 使用注意事项

- **不要从线程池内部 `get()` 等待同池尚未执行的任务**：可能耗尽全部 worker 造成死锁。此类场景需要拆池或使用独立线程等待。
- **`submit` 闭包大小**：闭包包含 `OneshotPromise` 的 `shared_ptr`（16B）+ `func` + `args` + `Model` 虚表指针（8B）。常见捕获（≤ 3 个指针或直接传 `std::function`）可命中 64B SBO；更多/更大的捕获会触发 Task 堆分配。
- **`submit_delayed` 范围限制**：超过时间轮窗口（默认 6s）的延迟会因取模提前触发，确需长延迟请在外层配合定时器。
- **关闭期间的提交**：`shutdown()` / `shutdown_now()` 之后调用 `submit*` 抛出 `NotRunning`；正在执行的任务不会被中断。
- **`QueueFull` 是背压信号**：建议捕获后短暂等待重试，而不是直接当致命错误。
