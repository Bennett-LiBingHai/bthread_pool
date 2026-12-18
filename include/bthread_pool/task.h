#pragma once
#include "bthread_pool/priority.h"
#include <cstdint>
#include <functional>
#include <new>
#include <type_traits>

namespace BThreadPool
{
/// 任务类 — SBO 类型擦除替代 std::function
///
/// 64 字节 SBO buffer 覆盖绝大多数 lambda：
///   - submit 包装的闭包 = OneshotPromise(shared_ptr 16B) + func + args + 虚表指针 8B
///   - 常见 lambda（捕获 2 指针 + 1 小值）+ promise ≈ 48-64 字节 → SBO 命中，零堆分配
///   - std::function（32B）作为 func 传入时 Model ≈ 56 字节 → 仍命中（旧 48B 会溢出）
///   - 超 SBO 的调用对象走堆分配
///
/// is_sbo_ 标志（而非 ptr_==buffer_ 指针比较）决定析构时是否释放内存：
///   移动后 source 的 is_sbo_ 保持原值不变（SBO 的 Model 仍在 source.buffer_ 中），
///   若用指针比较则会被误判为堆分配并在销毁悬空 buffer 时 UB。
///
/// 延迟调度由 TimeWheel 负责，Task 不携带 execute_time。
class Task
{
    /// SBO 缓冲区大小，覆盖常见 lambda 与捕获了 OneshotPromise 的 submit 闭包
    /// （promise 16B + 调用对象 + 参数 + 虚表指针 8B ≤ 64）
    static constexpr size_t SBO_SIZE = 64;

    // ========== 类型擦除骨架 ==========

    /// 抽象接口：所有 Model<F> 通过此基类统一访问
    struct Concept
    {
        Concept() = default;
        // 必须保留可移动构造：Model<F>::move_to 会用 Model(std::move(*this))
        // 构造新对象，基类子对象的移动构造被删除的话整个移动就编不过
        Concept(const Concept&) = default;
        Concept& operator=(const Concept&) = default;
        Concept(Concept&&) = default;
        Concept& operator=(Concept&&) = default;
        virtual ~Concept() = default;

        virtual void invoke() = 0;                   // 执行可调用对象
        virtual Concept* move_to(void* buffer) = 0;  // 移动构造到目标 buffer
    };

    /// 具体实现：存储任意可调用对象 F
    template <typename F>
    struct Model final : Concept
    {
        F func;  // 实际的可调用对象

        /// @tparam T 经 enable_if 排除 Model 自身。转发引用构造会参与重载决议：
        ///           对非 const 左值，它推导出 T = Model&（恒等转换）比拷贝构造的
        ///           const Model&（限定性转换）更优，于是抢走拷贝构造、报出
        ///           "拿 Model 去构造 F" 的费解错误。decay_t 剥掉引用和 cv，
        ///           三种自身形态一并排除。与 Task 的构造函数同理。
        template <typename T, typename = std::enable_if_t<!std::is_same_v<std::decay_t<T>, Model>>>
        explicit Model(T&& f) : func(std::forward<T>(f))
        {}

        void invoke() override { func(); }

        Concept* move_to(void* buffer) override { return ::new (buffer) Model(std::move(*this)); }
    };

public:
    /// 默认构造（供 MPMCQueue / WorkStealingQueue 预分配 slots 使用）
    Task() = default;

    /// 从任意可调用对象构造任务
    /// @tparam F         可调用对象类型（lambda、函数指针、std::function 等）
    /// @tparam           通过 enable_if 排除 Task 自身，防止与移动构造歧义
    /// @param  task_id   任务 ID（必传，调用方通过 next_task_id_ 分配）
    /// @param  callable  可调用对象
    /// @param  priority  优先级（默认 Normal）
    template <typename F, typename = std::enable_if_t<!std::is_same_v<std::decay_t<F>, Task>>>
    explicit Task(uint64_t task_id, F&& callable, Priority priority = Priority::Normal)
        : task_id_(task_id)
        , priority_(priority)
    {
        using M = Model<std::decay_t<F>>;
        // Model<F> 体积 ≤ SBO 且对齐兼容 → 就地构造，零堆分配
        // 否则 → 堆分配
        if constexpr (sizeof(M) <= SBO_SIZE && alignof(M) <= alignof(std::max_align_t))
        {
            ptr_ = ::new (buffer_) M(std::forward<F>(callable));
            is_sbo_ = true;
        }
        else
        {
            ptr_ = new M(std::forward<F>(callable));
            is_sbo_ = false;
        }
    }

    /// 析构：SBO → 调虚析构；堆分配 → 调虚析构 + 释放内存
    ~Task() { destroy(); }

    /// 移动构造：SBO 源 → move_to 到目标 buffer；堆源 → 窃取指针
    Task(Task&& other) noexcept : task_id_(other.task_id_), priority_(other.priority_)
    {
        if (other.ptr_)
        {
            if (other.is_sbo_)
            {
                ptr_ = other.ptr_->move_to(buffer_);
                is_sbo_ = true;
            }
            else
            {
                ptr_ = other.ptr_;
                other.ptr_ = nullptr;
                is_sbo_ = false;
            }
        }
    }

    /// 移动赋值：销毁当前 → 从 other 移动
    Task& operator=(Task&& other) noexcept
    {
        if (this != &other)
        {
            destroy();
            task_id_ = other.task_id_;
            priority_ = other.priority_;
            if (other.ptr_)
            {
                if (other.is_sbo_)
                {
                    ptr_ = other.ptr_->move_to(buffer_);
                    is_sbo_ = true;
                }
                else
                {
                    ptr_ = other.ptr_;
                    other.ptr_ = nullptr;
                    is_sbo_ = false;
                }
            }
        }
        return *this;
    }

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    // ---- 接口 ----

    /// 执行任务（内部捕获异常，不向外传播）
    void operator()();

    /// 获取任务优先级
    Priority get_priority() const noexcept { return priority_; }

    /// 获取任务 ID
    uint64_t get_id() const noexcept { return task_id_; }

private:
    /// 销毁当前持有的可调用对象，指针置空
    void destroy()
    {
        if (ptr_)
        {
            ptr_->~Concept();
            if (!is_sbo_)
                ::operator delete(ptr_);
            ptr_ = nullptr;
        }
    }

    // ---- 成员 ----
    /// SBO 缓冲区，对齐到 max_align_t 以兼容任意类型
    alignas(std::max_align_t) char buffer_[SBO_SIZE]{};
    Concept* ptr_ = nullptr;                // 指向 buffer_（SBO）或堆分配 Model<F>
    uint64_t task_id_ = 0;                  // 任务唯一 ID
    Priority priority_ = Priority::Normal;  // 任务优先级
    bool is_sbo_ = false;                   // true: ptr_ 指向 buffer_（析构时不 delete）
};

/// 编译期验证：Task 对齐必须 ≥ max_align_t，否则 MPMCQueue Slot 内 data 偏移可能不对齐
static_assert(
    alignof(Task) >= alignof(std::max_align_t),
    "Task alignment must be at least alignof(std::max_align_t) for SBO to work correctly");

}  // namespace BThreadPool
