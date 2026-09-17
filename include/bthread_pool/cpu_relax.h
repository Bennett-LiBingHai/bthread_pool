#pragma once
/// CPU 自旋提示：自旋等待时让核心进入低功耗状态，并阻止过激的内存序推测
/// （x86 用 pause，ARM 用 yield，其它平台退化为空实现）。
///
/// 单独成头文件是为了让 MPMCQueue 与 WorkerThread 共用同一份实现 —— 这段
/// #if 分支原先在 include/worker_thread.h 和 src/mpmc_queue.cpp 里各写了一份。
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
    #include <emmintrin.h>
#endif

namespace BThreadPool
{

inline void cpu_relax() noexcept
{
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
    _mm_pause();
#elif defined(__aarch64__) || defined(_M_ARM64)
    __asm__ volatile("yield");
#endif
}

}  // namespace BThreadPool
