#pragma once

#include <cstdint>

namespace BThreadPool
{
/// 线程池运行时统计信息快照
struct ThreadPoolStats
{
    /// 已提交任务总数
    uint64_t total_submitted = 0;

    /// 已完成任务总数
    uint64_t total_completed = 0;

    /// 被拒绝的任务总数（队列满时拒绝）
    uint64_t total_rejected = 0;

    /// 工作窃取成功次数
    uint64_t steal_success_count = 0;

    /// 工作窃取失败次数
    uint64_t steal_fail_count = 0;

    /// 全局队列当前任务数
    uint64_t global_queue_size = 0;

    /// 当前正在运行的工作线程数（含空闲等待的）
    uint64_t active_workers = 0;

    /// 已创建的工作线程总数（含已停止的）
    uint64_t total_workers = 0;

    /// submit_batch 调用次数
    uint64_t total_batch_submissions = 0;

    /// notify_one 实际调用次数
    uint64_t total_notifications = 0;
};

}  // namespace BThreadPool
