#pragma once

#include "bthread_pool/event_count.h"

#include <atomic>
#include <cstddef>
#include <exception>
#include <memory>
#include <type_traits>
#include <utility>

namespace BThreadPool
{
// ============================================================
// OneshotPromise — 自定义 std::promise / std::future 替代
//
// 设计目标：
//   1. 1 次堆分配（std::promise 需 2 次：promise 对象 + 内部 shared state）
//   2. EventCount (futex) 替代 mutex + condition_variable，无锁完成
//   3. set_value() 单线程（worker 独占 promise），无需同步
//
// SharedState::wait() 快速路径：
//   大部分场景 future.get() 在任务完成后才调用，先检查 ready_
//   直接返回，避免 prepare_wait() 访问 EventCount 的冷 cache line。
//   仅未就绪时才走完整的 prepare_wait → wait 路径。
//
// void 全特化：
//   SharedState<void> 省略 value_storage_，OneshotFuture<void>::get()
//   返回 void（C++ 模板语法要求全特化，否则 "void result = ..." 不合法）。
// ============================================================

template <typename R>
class OneshotFuture;

template <typename R>
class OneshotPromise;

// ---- non-void ---------------------------------------------------------

template <typename R>
struct SharedState
{
    std::atomic<bool> ready_{false};
    EventCount event_;
    bool has_exception_{false};

    // aligned storage：值构造后才占用，避免未初始化的额外开销
    alignas(R) unsigned char value_storage_[sizeof(R)];
    std::exception_ptr exception_;

    // ---- producer（worker 线程调用）----

    void set_value(R&& v)
    {
        ::new (value_storage_) R(std::move(v));
        ready_.store(true, std::memory_order_release);
        event_.notify_one();
    }

    void set_value(const R& v)
    {
        ::new (value_storage_) R(v);
        ready_.store(true, std::memory_order_release);
        event_.notify_one();
    }

    void set_exception(std::exception_ptr ex)
    {
        has_exception_ = true;
        exception_ = std::move(ex);
        ready_.store(true, std::memory_order_release);
        event_.notify_one();
    }

    // ---- consumer（future.get() 调用）----

    void wait()
    {
        // 快速路径：已就绪则直接返回，避免 prepare_wait() 访问 event_ 的冷 cache line
        if (ready_.load(std::memory_order_acquire))
            return;
        uint32_t gen = event_.prepare_wait();
        if (!ready_.load(std::memory_order_acquire))
            event_.wait(gen);
    }

    R take_value()
    {
        auto* p = reinterpret_cast<R*>(value_storage_);
        R result = std::move(*p);
        p->~R();
        return result;
    }

    // ---- cleanup ----

    // 显式声明默认构造：一旦声明了拷贝/移动构造，隐式默认构造就不再生成，
    // 而 make_shared<SharedState<R>>() 依赖它。
    SharedState() = default;

    // 内部持有 EventCount（不可复制/移动）和原地构造的 R，复制/移动语义
    // 无法自洽，显式删除以明确意图。
    SharedState(const SharedState&) = delete;
    SharedState& operator=(const SharedState&) = delete;
    SharedState(SharedState&&) = delete;
    SharedState& operator=(SharedState&&) = delete;

    ~SharedState()
    {
        if (ready_.load(std::memory_order_acquire) && !has_exception_)
            reinterpret_cast<R*>(value_storage_)->~R();
    }
};

// ---- void specialization -----------------------------------------------

template <>
struct SharedState<void>
{
    std::atomic<bool> ready_{false};
    EventCount event_;
    bool has_exception_{false};
    std::exception_ptr exception_;

    void set_value()
    {
        ready_.store(true, std::memory_order_release);
        event_.notify_one();
    }

    void set_exception(std::exception_ptr ex)
    {
        has_exception_ = true;
        exception_ = std::move(ex);
        ready_.store(true, std::memory_order_release);
        event_.notify_one();
    }

    void wait()
    {
        // 快速路径：已就绪则直接返回，避免 prepare_wait() 访问 event_ 的冷 cache line
        if (ready_.load(std::memory_order_acquire))
            return;
        uint32_t gen = event_.prepare_wait();
        if (!ready_.load(std::memory_order_acquire))
            event_.wait(gen);
    }
};

// ============================================================
// OneshotFuture<R> — 返回给 submit() 调用者
// ============================================================

template <typename R>
class OneshotFuture
{
public:
    OneshotFuture() = default;
    explicit OneshotFuture(std::shared_ptr<SharedState<R>> state) noexcept
        : state_(std::move(state))
    {}

    OneshotFuture(OneshotFuture&&) = default;
    OneshotFuture& operator=(OneshotFuture&&) = default;
    OneshotFuture(const OneshotFuture&) = delete;
    OneshotFuture& operator=(const OneshotFuture&) = delete;
    ~OneshotFuture() = default;

    /// 阻塞直到结果就绪，取走 value 或重抛 exception
    R get()
    {
        state_->wait();
        R result = take_result();
        state_.reset();
        return result;
    }

    /// 阻塞直到结果就绪（不取走结果）
    void wait() { state_->wait(); }

    /// 非阻塞检查结果是否就绪
    bool is_ready() const noexcept
    {
        return state_ && state_->ready_.load(std::memory_order_acquire);
    }

    /// 是否有效（未调用 get_future() 时返回 false）
    bool valid() const noexcept { return state_ != nullptr; }

private:
    R take_result()
    {
        if (state_->has_exception_)
        {
            auto ex = std::move(state_->exception_);
            state_.reset();
            std::rethrow_exception(ex);
        }
        return state_->take_value();
    }

    std::shared_ptr<SharedState<R>> state_;
};

// ---- void specialization（get() 返回 void）---------------------------------
// C++ 模板对 R=void 不会跳过语法检查：R result = ... 展开为 void result = ...
// 不合法，return result 在 void 函数中也不合法。因此必须全特化，不能靠 if constexpr。

template <>
class OneshotFuture<void>
{
public:
    OneshotFuture() = default;
    explicit OneshotFuture(std::shared_ptr<SharedState<void>> state) noexcept
        : state_(std::move(state))
    {}

    OneshotFuture(OneshotFuture&&) = default;
    OneshotFuture& operator=(OneshotFuture&&) = default;
    OneshotFuture(const OneshotFuture&) = delete;
    OneshotFuture& operator=(const OneshotFuture&) = delete;
    ~OneshotFuture() = default;

    void get()
    {
        state_->wait();
        if (state_->has_exception_)
        {
            auto ex = std::move(state_->exception_);
            state_.reset();
            std::rethrow_exception(ex);
        }
        state_.reset();
    }

    void wait() { state_->wait(); }

    bool is_ready() const noexcept
    {
        return state_ && state_->ready_.load(std::memory_order_acquire);
    }

    bool valid() const noexcept { return state_ != nullptr; }

private:
    std::shared_ptr<SharedState<void>> state_;
};

// ============================================================
// OneshotPromise<R> — lambda 捕获，worker 线程调用 set_value
// ============================================================

template <typename R>
class OneshotPromise
{
public:
    OneshotPromise() : state_(std::make_shared<SharedState<R>>()) {}

    OneshotFuture<R> get_future() { return OneshotFuture<R>(state_); }

    void set_value(R&& v) { state_->set_value(std::move(v)); }
    void set_value(const R& v) { state_->set_value(v); }

    void set_exception(std::exception_ptr ex) { state_->set_exception(std::move(ex)); }

private:
    std::shared_ptr<SharedState<R>> state_;
};

// ---- void specialization（set_value 无参）------------------------------

template <>
class OneshotPromise<void>
{
public:
    OneshotPromise() : state_(std::make_shared<SharedState<void>>()) {}

    OneshotFuture<void> get_future() { return OneshotFuture<void>(state_); }

    void set_value() { state_->set_value(); }

    void set_exception(std::exception_ptr ex) { state_->set_exception(std::move(ex)); }

private:
    std::shared_ptr<SharedState<void>> state_;
};

}  // namespace BThreadPool
