#pragma once

#include "idle_mode.h"
#include <chrono>
#include <cstddef>
#include <thread>

/// 线程池配置结构体
struct ThreadPoolConfig {
    /// 核心线程数（默认等于硬件并发数）
    size_t core_threads = std::thread::hardware_concurrency();

    /// 最大线程数（弹性扩容上限，默认为核心线程数的 2 倍）
    size_t max_threads = core_threads * 2;

    /// 全局队列容量
    size_t queue_capacity = 1024;

    /// 每个工作线程本地队列容量
    size_t local_queue_capacity = 256;

    /// 从全局队列批量拉取的任务数
    size_t batch_size = 8;

    /// 是否启用工作窃取
    bool enable_work_stealing = true;

    /// 空闲模式（Balanced / LowLatency / LowPower）
    IdleMode idle_mode = IdleMode::Balanced;

    /// 时间轮槽数（M5 启用）
    size_t time_wheel_slots = 60;

    /// 时间轮每槽毫秒数（M5 启用）
    size_t time_wheel_tick_ms = 100;

    /// 扩容冷却时间，避免短时间内反复扩缩（M5）
    std::chrono::milliseconds scale_cooldown = std::chrono::seconds(5);

    /// 非核心线程空闲超时（M5 弹性缩容用）
    std::chrono::milliseconds idle_timeout = std::chrono::seconds(30);
};
