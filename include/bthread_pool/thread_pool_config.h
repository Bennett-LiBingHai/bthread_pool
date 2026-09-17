#pragma once

#include "bthread_pool/idle_mode.h"
#include <chrono>
#include <cmath>
#include <cstddef>
#include <thread>

namespace BThreadPool
{
/// 线程池配置结构体
struct ThreadPoolConfig
{
    /// 核心线程数（默认留一个核给主线程、时间轮和监控线程；配合其他项目使用时建议按需调小）
    size_t core_threads = std::max(1u, std::thread::hardware_concurrency() - 1);

    /// 最大线程数（弹性扩容上限，默认为核心线程数，非IO密集任务无意义）
    size_t max_threads = core_threads;

    /// 全局队列容量
    size_t queue_capacity = 1024;

    /// 每个工作线程本地队列容量
    size_t local_queue_capacity = 256;

    /// 从全局队列批量拉取的任务数（运行时 clamp 为 ≤ local_queue_capacity/2）
    size_t batch_size = 64;

    /// 是否启用工作窃取
    bool enable_work_stealing = true;

    /// 空闲模式（Balanced / LowLatency / LowPower）
    IdleMode idle_mode = IdleMode::Balanced;

    /// 时间轮槽数
    size_t time_wheel_slots = 60;

    /// 时间轮每槽毫秒数
    size_t time_wheel_tick_ms = 100;

    /// 扩容冷却时间，避免短时间内反复扩缩
    std::chrono::milliseconds scale_cooldown = std::chrono::seconds(5);

    /// 非核心线程空闲超时，缩容用
    std::chrono::milliseconds idle_timeout = std::chrono::seconds(30);

    /// 通知阈值：入队后全局队列大小 ≤ 此值时才 notify_one（减少无效 syscall）
    size_t notify_threshold = 4;

    /// 每次 work stealing 最多检查的 peer 数（减少全部遍历的 CAS 开销）
    size_t steal_max_peers = 5;
};

}  // namespace BThreadPool
