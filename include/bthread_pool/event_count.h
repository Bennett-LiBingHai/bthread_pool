#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

#ifndef EC_USE_FUTEX
    #if defined(__linux__)
        #define EC_USE_FUTEX 1
    #endif
#endif

#ifndef EC_USE_WAITONADDRESS
    #if defined(_WIN32)
        #define EC_USE_WAITONADDRESS 1
    #endif
#endif

#if !defined(EC_USE_FUTEX) && !defined(EC_USE_WAITONADDRESS)
    #include <condition_variable>
    #include <mutex>
#endif

namespace BThreadPool
{
/// 事件计数器（Event Count），用于无锁队列的等待/唤醒。
///
/// 核心原理：单调递增的代数计数器。
/// - prepare_wait() 捕获当前代数
/// - wait(gen) 仅在代数未变时阻塞
/// - notify_one/all 递增代数并唤醒
///
/// 避免传统 condition_variable 的 "notify 在 wait 前丢失" 问题：
/// 生产者和消费者之间通过代数变化来通信，而非依赖 notify 是否恰好命中等待者。
///
/// 平台实现：
/// - Linux:   futex (FUTEX_WAIT_PRIVATE / FUTEX_WAKE_PRIVATE)
/// - Windows: WaitOnAddress / WakeByAddressSingle
/// - 其他:    condition_variable + mutex 兜底（src/event_count.cpp）
class EventCount
{
public:
    EventCount() = default;
    ~EventCount() = default;

    EventCount(const EventCount&) = delete;
    EventCount& operator=(const EventCount&) = delete;
    EventCount(EventCount&&) = delete;
    EventCount& operator=(EventCount&&) = delete;

    /// 捕获当前代数，供后续 wait/wait_for 比对
    uint32_t prepare_wait() const noexcept { return count_.load(std::memory_order_acquire); }

    /// 唤醒一个等待者
    void notify_one() noexcept;

    /// 唤醒所有等待者
    void notify_all() noexcept;

    /// 阻塞直到代数变化（无限期，LowPower 模式）
    void wait(uint32_t expected) noexcept;

    /// 阻塞直到代数变化或超时
    /// @return true 代数已变，false 超时
    bool wait_for(uint32_t expected, std::chrono::microseconds timeout) noexcept;

private:
    void wake_one() noexcept;
    void wake_all() noexcept;
    bool wait_internal(uint32_t expected, std::chrono::microseconds* timeout) noexcept;

    // uint32_t：兼容 Linux futex（要求 32 位操作数）和 Win32 WaitOnAddress
    alignas(64) std::atomic<uint32_t> count_{0};

#if !defined(EC_USE_FUTEX) && !defined(EC_USE_WAITONADDRESS)
    // 兜底实现使用的同步原语
    std::mutex mtx_;
    std::condition_variable cv_;
#endif
};

}  // namespace BThreadPool
