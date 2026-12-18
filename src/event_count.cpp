#include "bthread_pool/event_count.h"
#include <climits>

// 平台实现所需的系统头。必须放在 namespace 之外 —— 包进 BThreadPool 会把
// 系统头里的声明一并拽进命名空间。这些宏由 event_count.h 自动探测后定义。
#if defined(EC_USE_FUTEX)
    #include <linux/futex.h>
    #include <sys/syscall.h>
    #include <unistd.h>
#elif defined(EC_USE_WAITONADDRESS)
    #include <windows.h>
#endif

namespace BThreadPool
{
// ============================================================
// 通用入口（调用平台相关的内部实现）
// ============================================================

void EventCount::notify_one() noexcept
{
    count_.fetch_add(1, std::memory_order_release);
    wake_one();
}

void EventCount::notify_all() noexcept
{
    count_.fetch_add(1, std::memory_order_release);
    wake_all();
}

void EventCount::wait(uint32_t expected) noexcept
{
    if (count_.load(std::memory_order_acquire) != expected)
        return;
    wait_internal(expected, nullptr);
}

bool EventCount::wait_for(uint32_t expected, std::chrono::microseconds timeout) noexcept
{
    if (count_.load(std::memory_order_acquire) != expected)
        return true;
    return wait_internal(expected, &timeout);
}

// ============================================================
// 平台实现
// ============================================================

#if defined(EC_USE_FUTEX)
// ==================== Linux futex ====================

void EventCount::wake_one() noexcept
{
    //调用SYS_futex系统调用(等待者绑定的地址、进程私有FUTEX(FUTEX_WAKE多进程共享),最多唤醒个数,超时时间),FUTEX_WAIT是等待
    syscall(SYS_futex, reinterpret_cast<uint32_t*>(&count_), FUTEX_WAKE_PRIVATE, 1, nullptr,
            nullptr, 0);
}

void EventCount::wake_all() noexcept
{
    syscall(SYS_futex, reinterpret_cast<uint32_t*>(&count_), FUTEX_WAKE_PRIVATE, INT_MAX, nullptr,
            nullptr, 0);
}

//count_不等于expected(只有唤醒操作才会改变count_) 或超时 才会返回
bool EventCount::wait_internal(uint32_t expected, std::chrono::microseconds* timeout) noexcept
{
    for (;;)
    {
        if (timeout)
        {
            auto sec = std::chrono::duration_cast<std::chrono::seconds>(*timeout);
            auto nsec = std::chrono::duration_cast<std::chrono::nanoseconds>(*timeout - sec);
            struct timespec ts = {static_cast<time_t>(sec.count()),
                                  static_cast<long>(nsec.count())};
            syscall(SYS_futex, reinterpret_cast<uint32_t*>(&count_), FUTEX_WAIT_PRIVATE, expected,
                    &ts, nullptr, 0);
        }
        else
        {
            syscall(SYS_futex, reinterpret_cast<uint32_t*>(&count_), FUTEX_WAIT_PRIVATE, expected,
                    nullptr, nullptr, 0);
        }

        // 检查是否真的被唤醒（区别于假唤醒 / 信号中断）
        if (count_.load(std::memory_order_acquire) != expected)
            return true;

        if (timeout)
        {
            // futex 超时也会返回，此时 count 未变 → 超时
            return false;
        }
        // 无超时：假唤醒，继续等待
    }
}

#elif defined(EC_USE_WAITONADDRESS)
// ==================== Windows WaitOnAddress ====================

void EventCount::wake_one() noexcept
{
    WakeByAddressSingle(reinterpret_cast<uint32_t*>(&count_));
}

void EventCount::wake_all() noexcept
{
    WakeByAddressAll(reinterpret_cast<uint32_t*>(&count_));
}

bool EventCount::wait_internal(uint32_t expected, std::chrono::microseconds* timeout) noexcept
{
    for (;;)
    {
        DWORD ms =
            timeout ? static_cast<DWORD>(
                          std::chrono::duration_cast<std::chrono::milliseconds>(*timeout).count())
                    : INFINITE;

        WaitOnAddress(reinterpret_cast<uint32_t*>(&count_), &expected, sizeof(expected), ms);

        if (count_.load(std::memory_order_acquire) != expected)
            return true;
        if (timeout)
            return false;
    }
}

#else
// ==================== 兜底：condition_variable + mutex ====================

void EventCount::wake_one() noexcept
{
    // 持锁确保与 wait_internal 的双检形成 happens-before：
    // wait 持锁时，要么看到新的 count（快速路径返回），
    // 要么已进入 cv_.wait（能收到本次 notify）
    {
        std::lock_guard<std::mutex> lk(mtx_);
    }
    cv_.notify_one();
}

void EventCount::wake_all() noexcept
{
    {
        std::lock_guard<std::mutex> lk(mtx_);
    }
    cv_.notify_all();
}

bool EventCount::wait_internal(uint32_t expected, std::chrono::microseconds* timeout) noexcept
{
    std::unique_lock<std::mutex> lk(mtx_);
    // 持锁后双检：防止 submit 在 prepare_wait 之后、加锁之前
    // 递增了 count_（此时 notify 会因为我们还没 wait 而丢失，
    // 但双检能读到新 count 值从而直接返回）
    if (count_.load(std::memory_order_acquire) != expected)
        return true;

    if (timeout)
    {
        cv_.wait_for(lk, *timeout);
    }
    else
    {
        cv_.wait(lk);
    }

    return count_.load(std::memory_order_acquire) != expected;
}

#endif

}  // namespace BThreadPool
