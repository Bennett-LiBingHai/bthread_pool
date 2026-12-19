# bthread_pool

面向现代多核 CPU 的 C++20 高性能线程池组件（命名空间 `BThreadPool`）。采用工作窃取调度模型 + 无锁队列 + OneshotPromise + 缓存友好设计，追求低调度开销与高并发吞吐。

## 特性

- **工作窃取调度**：全局无锁 MPMC 队列（Vyukov Sequence-Cell 算法）+ 每 worker 本地 Chase-Lev SPSC 队列，本地 LIFO 执行、thief 端 FIFO 窃取。
- **三级优先级**：`High` / `Normal` / `Low` 三个本地队列，带防饥饿轮转。
- **弹性扩缩容**：根据全局队列利用率自动扩容，非核心线程空闲超时自动缩容，带冷却窗口防震荡。
- **延迟任务**：内置单层级时间轮（`submit_delayed`）。
- **批处理提交**：`submit_batch` 一次入队多个任务、共享一次唤醒。
- **高效结果传递**：`OneshotPromise` / `OneshotFuture` 替代 `std::promise`，1 次堆分配 + EventCount 同步。
- **SBO 任务封装**：`Task` 用 64 字节内联缓冲区做类型擦除，常见 lambda 零堆分配。
- **无锁等待/唤醒**：`EventCount` 基于 Linux futex / Windows `WaitOnAddress`，其他平台降级为 `condition_variable`。
- **三种空闲策略**：`Balanced`（默认）、`LowLatency`、`LowPower`。
- **零第三方依赖**：仅依赖标准库与平台线程 API。

详细架构与设计权衡见 [docs/system-design.md](docs/system-design.md)，完整接口说明见 [docs/api.md](docs/api.md)。

## 构建与测试

要求：CMake ≥ 3.20、C++20 编译器（GCC 13 / Clang 18 验证通过）、GitHub CI 使用 Ninja；测试需要 Google Test。

```bash
cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

作为顶层项目构建时 `BUILD_TESTS` 默认开启。测试覆盖 Task、MPMCQueue、WorkStealingQueue、EventCount、TimeWheel 与 ThreadPool。

性能基准测试为手写程序，不依赖 Google Benchmark，需手动运行：

```bash
./build/bench_thread_pool
./build/bench_compare_pools   # 与 Boost.Asio thread_pool 对比（Asio 头文件裁剪后位于 lib/boost）
```

对比测试结果与分析见 [docs/benchmark-report.md](docs/benchmark-report.md)。

安装与卸载：

```bash
cmake --install build --prefix /your/prefix
cmake --build build --target uninstall
```

## 集成使用

方式一：`find_package`

```cmake
find_package(bthread_pool REQUIRED)
target_link_libraries(your_target PRIVATE bthread_pool::bthread_pool)
```

方式二：`add_subdirectory`

```cmake
add_subdirectory(thread_pool)
target_link_libraries(your_target PRIVATE bthread_pool::bthread_pool)
```

公开头文件均位于 `include/bthread_pool/` 下，包含时带目录前缀，所有公开类型在 `BThreadPool` 命名空间内。

## 快速上手

```cpp
#include "bthread_pool/thread_pool.h"

using namespace BThreadPool;

int main()
{
    ThreadPoolConfig cfg;
    cfg.core_threads = 4;
    cfg.max_threads = 8;  // 0 表示与 core_threads 相同

    ThreadPool pool(cfg);

    // 普通任务，返回 OneshotFuture
    auto fut = pool.submit([](int a, int b) { return a + b; }, 10, 20);
    int result = fut.get();  // 30

    // 带优先级的任务
    pool.submit_with_priority(Priority::High, [] { /* 紧急任务 */ });

    // 延迟任务（时间轮调度）
    pool.submit_delayed(std::chrono::milliseconds(500), [] { /* 500ms 后执行 */ });

    // 批量提交（fire-and-forget，不返回 future）
    std::vector<std::function<void()>> tasks;
    for (int i = 0; i < 1000; ++i)
    {
        tasks.emplace_back([i] { /* work */ });
    }
    pool.submit_batch(tasks.begin(), tasks.end());

    // 运行统计
    auto stats = pool.get_stats();

    pool.shutdown();  // 优雅关闭；shutdown_now() 为立即丢弃未执行任务
}
```

## 核心 API

| 接口 | 说明 |
| --- | --- |
| `submit(func, args...)` | 提交任务，返回 `OneshotFuture<R>` |
| `submit_with_priority(priority, func, args...)` | 按优先级提交 |
| `submit_delayed(delay, func, args...)` | 延迟提交，由时间轮在到期后入队 |
| `submit_delayed_with_priority(delay, priority, func, args...)` | 带优先级的延迟提交 |
| `submit_batch(first, last)` | 批量提交，迭代器解引用得到 `void()` 可调用对象 |
| `shutdown()` | 优雅关闭：等待已提交任务完成 |
| `shutdown_now()` | 立即关闭：丢弃未执行任务 |
| `is_running()` | 查询运行状态 |
| `get_stats()` | 获取 `ThreadPoolStats` 统计快照 |

提交失败时抛出异常层次中的类型（基类 `BThreadPool::Exception`）：

- `QueueFull` — 全局队列已满（背压信号，可稍后重试）
- `NotRunning` — 线程池已停止
- `InvalidConfig` — 构造参数非法

任务内部抛出的异常会通过 `OneshotFuture::get()` 重新抛出，不会终止 worker 线程。

## 配置项（ThreadPoolConfig）

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `core_threads` | `max(1, hardware_concurrency - 1)` | 核心线程数 |
| `max_threads` | `0`（跟随 `core_threads`） | 弹性扩容上限 |
| `queue_capacity` | `1024` | 全局队列容量 |
| `local_queue_capacity` | `256` | 每 worker 本地队列容量 |
| `batch_size` | `64` | 从全局队列批量拉取的数量 |
| `enable_work_stealing` | `true` | 是否启用工作窃取 |
| `idle_mode` | `IdleMode::Balanced` | 空闲策略（`LowLatency` / `Balanced` / `LowPower`） |
| `time_wheel_slots` | `60` | 时间轮槽数 |
| `time_wheel_tick_ms` | `100` | 每槽毫秒数（默认窗口 6s） |
| `scale_cooldown` | `5s` | 扩缩容冷却时间 |
| `idle_timeout` | `30s` | 非核心线程空闲缩容超时 |
| `notify_threshold` | `4` | 队列规模 ≤ 此值时才唤醒 worker |
| `steal_max_peers` | `5` | 每次窃取最多检查的 peer 数 |

## 目录结构

```
thread_pool/
├── include/bthread_pool/     # 公开头文件
│   ├── thread_pool.h         # ThreadPool 主接口与提交模板
│   ├── thread_pool_config.h  # 配置结构体
│   ├── thread_pool_stats.h   # 统计结构体
│   ├── exception.h           # 异常层次
│   ├── task.h                # SBO 类型擦除 Task
│   ├── oneshot_promise.h     # OneshotPromise / OneshotFuture
│   ├── worker_thread.h       # 工作线程
│   ├── work_stealing_queue.h # Chase-Lev SPSC 本地队列
│   ├── mpmc_queue.h          # Vyukov MPMC 全局队列
│   ├── event_count.h         # EventCount 同步原语
│   ├── time_wheel.h          # 单层级时间轮
│   ├── cpu_relax.h           # 平台自旋提示
│   ├── priority.h            # Priority 枚举
│   └── idle_mode.h           # IdleMode 枚举
├── src/                      # 对应实现
├── test/                     # Google Test 单元测试 + 性能基准
├── lib/boost/                # 裁剪后的 Boost.Asio 头文件（仅 thread_pool/post 依赖，供对比基准使用）
├── cmake/                    # find_package / uninstall 模板
├── docs/                     # 架构设计文档与里程碑
├── .github/workflows/ci.yml  # CI 配置
└── CMakeLists.txt
```

## 开发与 CI

- 代码风格：`.clang-format`（clang-format 18.1.8），静态检查：`.clang-tidy`
- 本地钩子：`pip install pre-commit && pre-commit install`，全量检查 `pre-commit run --all-files`
- CI 在 Linux 上运行：pre-commit 文本/格式检查、GCC 13 与 Clang 18 × Debug/Release 编译与单测、TSan、ASan、UBSan、clang-tidy
- 可手动以 sanitizer 构建：

```bash
cmake -B build-asan -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -DCMAKE_CXX_FLAGS="-fsanitize=address -fno-omit-frame-pointer -g"
cmake --build build-asan --parallel
ctest --test-dir build-asan --output-on-failure
```

TSan 在较新内核上需先 `sudo sysctl vm.mmap_rnd_bits=28` 再运行（见 CI 配置）。

## 已知限制

- 任务中做长时间阻塞 IO 或同步等待同池内任务结果，可能耗尽工作线程甚至死锁。
- 任务执行时间远小于调度开销（~0.3μs 量级）时，线程池反而可能降低性能，建议合并细粒度任务。
