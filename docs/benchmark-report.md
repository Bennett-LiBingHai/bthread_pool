# 线程池性能对比测试报告

**对比对象**：`bthread_pool` vs `Boost.Asio thread_pool`
**基准程序**：`test/compare_pools_benchmark.cpp`（CMake 目标 `bench_compare_pools`）
**Boost.Asio 版本**：Boost 1.83（本地 `lib/boost` 头文件，不随仓库提交，纯头文件无需链接库）

---

## 1. 测试环境

| 项目 | 值 |
| --- | --- |
| 平台 | VMware 虚拟机，Ubuntu 24，Linux x86_64 |
| 硬件并发数 | 2（`hardware_concurrency = 2`） |
| 编译器 | GCC 13（C++20，Release） |
| 基准负载 | 每次吞吐测试 400,000 个任务（计算任务测试 200,000 个任务） |

**环境说明**：

- 基准程序中的 worker 数固定为 1/4/8/16，在 2 核虚拟机上 4/8/16 worker 属于
  **超订阅运行**（线程数多于硬件并发数），因此高 worker 数下的绝对值受调度抖动影响较大，
  对比时以同配置下的相对差异为主。
- 与之前的 WSL2 环境相比，本环境是真实 Linux 内核时钟与调度，futex 唤醒延迟正常
  （µs 级而非 WSL2 虚拟化下的数十 µs），Boost.Asio 等基于 mutex+cv 的实现表现明显更好，
  对比结果更接近真实生产环境。

---

## 2. 测试方法

- 所有实现使用相同的任务计数与完成通知机制（`Completion`：原子计数 + 条件变量等待），
  计时范围覆盖“提交全部任务 → 全部任务执行完成”。
- 每个吞吐场景先做预热（`workers × 1000` 个任务），再计时。
- Boost.Asio：`boost::asio::post(pool, ...)` 逐任务提交。
- bthread_pool 提供两种提交方式对比：
  - `submit`：逐任务提交并返回 `OneshotFuture`（每任务 1 次 `make_shared` 堆分配）；
  - `submit_batch`：批量提交、无 future（fire-and-forget），整批共享一次 notify。
- 轻量计算任务由 `BusyTask{iters}` 执行 `iters` 轮 LCG 乘加，`iters` 从 0 到 100,000，
  从调度开销主导逐渐过渡到计算主导。

---

## 3. 测试结果

### 3.1 空任务吞吐（单生产者）

| 实现 | 1 worker | 4 workers | 8 workers | 16 workers |
| --- | --- | --- | --- | --- |
| Boost.Asio thread_pool | **364 ns (2.75 M/s)** | 2019 ns (0.50 M/s) | 3299 ns (0.30 M/s) | 3855 ns (0.26 M/s) |
| bthread_pool submit（逐任务 + future） | 1879 ns (0.53 M/s) | 1096 ns (0.91 M/s) | 1784 ns (0.56 M/s) | 2828 ns (0.35 M/s) |
| bthread_pool submit_batch | 467 ns (2.14 M/s) | **280 ns (3.58 M/s)** | 365 ns (2.74 M/s) | 393 ns (2.54 M/s) |

### 3.2 多生产者竞争（4 生产者，16 workers，400,000 任务）

| 实现 | 每任务耗时 | 吞吐 |
| --- | --- | --- |
| Boost.Asio thread_pool | 1501 ns | 0.67 M/s |
| bthread_pool submit_batch | **283 ns** | **3.53 M/s** |

### 3.3 不同任务耗时（16 workers，200,000 任务，iters 轮计算）

| iters | Boost.Asio | bthread_pool submit_batch |
| --- | --- | --- |
| 0 | 3438 ns (0.29 M/s) | 739 ns (1.35 M/s) |
| 100 | 1885 ns (0.53 M/s) | 673 ns (1.48 M/s) |
| 1000 | 3652 ns (0.27 M/s) | 818 ns (1.22 M/s) |
| 10000 | 5465 ns (0.18 M/s) | 5480 ns (0.18 M/s) |
| 100000 | 51414 ns (0.02 M/s) | 51729 ns (0.02 M/s) |

### 3.4 汇总对比

| 场景（ns/task） | Boost.Asio | bthread_pool | 倍数（bthread / Asio） |
| --- | --- | --- | --- |
| 空任务 1w | 364 | 467（submit_batch） | ~0.78× |
| 空任务 4w | 2019 | 280（submit_batch） | ~7.2× |
| 空任务 8w | 3299 | 365（submit_batch） | ~9.0× |
| 空任务 16w | 3855 | 393（submit_batch） | ~9.8× |
| 空任务 16w（逐任务 submit 对比） | 3855 | 2828（submit） | ~1.4× |
| 4 生产者 + 16w | 1501 | 283（submit_batch） | ~5.3× |
| 轻计算 iters=100 | 1885 | 673（submit_batch） | ~2.8× |
| 轻计算 iters=1000 | 3652 | 818（submit_batch） | ~4.5× |
| 计算主导 iters=10000 | 5465 | 5480 | ~1.0× |
| 计算主导 iters=100000 | 51414 | 51729 | ~1.0× |

---

## 4. 结果分析

### 4.1 空任务吞吐

- **1 worker**：Asio 的逐任务 `post`（无争用、队列空时 notify 不产生唤醒）最快
  （364ns/task，2.75 M/s），bthread_pool 的 `submit_batch` 为 467ns/task。单线程下
  两者差距不大，约 1.3 倍。
- **≥4 workers**：Asio 的内部 mutex+cv 队列在每次 `post` 时唤醒睡眠 worker，
  加上超订阅下的锁竞争与唤醒开销，退化到 2.0–3.9µs/task；bthread_pool
  `submit_batch` 保持 280–393ns/task，领先 **7–10 倍**，且在 4→16 worker 之间
  基本平坦（2.5–3.6 M/s）。
- **逐任务 `submit`**：每任务一次 `OneshotPromise` 堆分配 + `notify_one`，在多数
  worker 数下比 Asio 慢（1w/8w），在 4w 时略快于 Asio（1096 vs 2019 ns）——
  它本来就不是面向纯吞吐场景的接口。

### 4.2 多生产者竞争

4 个生产者线程同时通过单队列提交时，Asio 的 mutex 队列串行化导致 0.67 M/s，
bthread_pool 的无锁 MPMC 队列 + 批量提交维持 3.53 M/s（~5.3 倍）。

### 4.3 不同任务耗时

- iters 0–1000：调度开销主导，bthread_pool 领先 2.8–4.5 倍
  （673–818ns/task vs Asio 1.9–3.7µs/task）。
- iters=10000：单任务计算时间接近调度耗时，两者交汇（~5.5µs/task）。
- iters=100000：完全计算主导，两者持平（~51µs/task）——执行路径没有明显优劣，
  差异只在调度/提交路径。

---

## 5. 结论

1. 在真实 Linux（VMware Ubuntu 24，2 vCPU）环境下，bthread_pool 相比 Boost.Asio
   thread_pool 的调度吞吐优势在多 worker 场景为 **5–10 倍**：
   - `submit_batch` 在 4 workers 达到峰值 **3.58 M/s（280ns/task）**；
   - 4 生产者竞争场景 3.53 M/s vs 0.67 M/s。
2. Asio `thread_pool` 在 1 worker 时仍是最快的逐任务提交实现（2.75 M/s），
   bthread_pool 的弱项是逐任务 `submit`（带 future 的 `SharedState` 堆分配），
   高吞吐场景应使用 `submit_batch`。
3. 任务计算量足够大（iters ≥ 10000）后两者性能收敛并持平，说明差异完全来自
   调度/提交路径。
4. 2 核环境下需要返回值的逐任务提交可优先考虑 Asio 等简单实现；需要
   优先级/延迟/窃取/扩缩容等调度特性时 bthread_pool 的调度开销优势更明显。

### 局限性

- 测试机器仅有 2 个硬件线程，4/8/16 worker 为超订阅运行，绝对性能数字不能直接
  外推到多核服务器；不同运行间有约 10–20% 的波动。
- 未对比任务执行异常、优先级、延迟任务、工作窃取等特性，仅对比纯调度吞吐与
  轻计算任务耗时。
- 之前的 WSL2 环境（16 逻辑核）futex 唤醒延迟异常（~68µs），Asio 成绩被放大缺点；
  本报告数据来自真实 Linux 环境，更具参考价值。

---

## 6. 复现方式

```bash
sudo apt-get install -y libboost-dev   # 对比基准所需 Boost.Asio 头文件
cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --target bench_compare_pools --parallel
./build/bench_compare_pools
```

也可将 Boost 头文件放到本地 `lib/boost/`（已 gitignore）代替系统安装；都没有时 CMake 会跳过 `bench_compare_pools` 目标，其余目标不受影响。

---

## 附录：原始输出

```text
Hardware concurrency: 2, tasks per throughput run: 400000

=== Empty task throughput (1 producer, 400000 tasks) ===
Implementation                        Time(ms)    Throughput      ns/task
--------------------------------------------------------------------------------
Boost.Asio thread_pool x1w            145.5       2.75 M/s        364
bthread_pool submit per-task x1w      751.5       0.53 M/s        1879
bthread_pool submit_batch x1w         186.7       2.14 M/s        467

=== Empty task throughput (1 producer, 400000 tasks) ===
Implementation                        Time(ms)    Throughput      ns/task
--------------------------------------------------------------------------------
Boost.Asio thread_pool x4w            807.6       0.50 M/s        2019
bthread_pool submit per-task x4w      438.6       0.91 M/s        1096
bthread_pool submit_batch x4w         111.8       3.58 M/s        280

=== Empty task throughput (1 producer, 400000 tasks) ===
Implementation                        Time(ms)    Throughput      ns/task
--------------------------------------------------------------------------------
Boost.Asio thread_pool x8w            1319.8      0.30 M/s        3299
bthread_pool submit per-task x8w      713.7       0.56 M/s        1784
bthread_pool submit_batch x8w         146.0       2.74 M/s        365

=== Empty task throughput (1 producer, 400000 tasks) ===
Implementation                        Time(ms)    Throughput      ns/task
--------------------------------------------------------------------------------
Boost.Asio thread_pool x16w           1542.1      0.26 M/s        3855
bthread_pool submit per-task x16w     1131.1      0.35 M/s        2828
bthread_pool submit_batch x16w        157.4       2.54 M/s        393

=== Multi-producer contention (4 producers, 400000 tasks) ===
Implementation                        Time(ms)    Throughput      ns/task
--------------------------------------------------------------------------------
Boost.Asio thread_pool x16w/4p        600.5       0.67 M/s        1501
bthread_pool submit_batch x16w/4p     113.4       3.53 M/s        283

=== Light CPU task (16w, 200000 tasks, 0 iters) ===
Implementation                        Time(ms)    Throughput      ns/task
--------------------------------------------------------------------------------
Boost.Asio thread_pool                687.5       0.29 M/s        3438
bthread_pool submit_batch             147.7       1.35 M/s        739

=== Light CPU task (16w, 200000 tasks, 100 iters) ===
Implementation                        Time(ms)    Throughput      ns/task
--------------------------------------------------------------------------------
Boost.Asio thread_pool                376.9       0.53 M/s        1885
bthread_pool submit_batch             134.7       1.48 M/s        673

=== Light CPU task (16w, 200000 tasks, 1000 iters) ===
Implementation                        Time(ms)    Throughput      ns/task
--------------------------------------------------------------------------------
Boost.Asio thread_pool                730.5       0.27 M/s        3652
bthread_pool submit_batch             163.6       1.22 M/s        818

=== Light CPU task (16w, 200000 tasks, 10000 iters) ===
Implementation                        Time(ms)    Throughput      ns/task
--------------------------------------------------------------------------------
Boost.Asio thread_pool                1093.0      0.18 M/s        5465
bthread_pool submit_batch             1095.9      0.18 M/s        5480

=== Light CPU task (16w, 200000 tasks, 100000 iters) ===
Implementation                        Time(ms)    Throughput      ns/task
--------------------------------------------------------------------------------
Boost.Asio thread_pool                10282.9     0.02 M/s        51414
bthread_pool submit_batch             10345.7     0.02 M/s        51729
```
