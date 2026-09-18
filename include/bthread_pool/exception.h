#pragma once

#include <stdexcept>
#include <string>

namespace BThreadPool
{

/// 本库抛出的所有异常的基类。
///
/// 存在的意义是【调用方用一个 catch 就能兜住整个库】，而不必去猜它内部用了
/// 哪些标准异常。那个"猜"是真问题：库的实现细节一变（比如某处从 runtime_error
/// 改成 invalid_argument），调用方写好的 catch 就静默失效 —— 而异常穿出线程
/// 入口或 main 的后果是 std::terminate。
///
/// 放在 BThreadPool 命名空间里而不是全局：这是个库，不该往全局命名空间塞名字。
/// （基类名因此不需要 BTP 前缀 —— 命名空间已经解决了冲突问题。）
class Exception : public std::runtime_error
{
public:
    using std::runtime_error::runtime_error;
};

/// 任务队列已满，任务被拒绝。
///
/// 【这个类型是给调用方做控制流用的，不是给他打日志用的。】
///
/// 队列满是【背压信号】：调用方通常要据此停止接收新工作、等一会儿再重试，
/// 而不是当成致命错误处理。所以它必须和"真的出错了"区分得开。
///
/// 靠比对 what() 字符串是不行的 —— 改一个文案就破坏了所有调用方，而且是
/// 静默破坏：catch 不到，异常继续往上穿，最后 terminate。
class QueueFull : public Exception
{
public:
    QueueFull() : Exception("task queue is full") {}
};

/// 线程池已停止，不再接受新任务。
///
/// 和 QueueFull 的区别对调用方很重要：队列满等一会儿重试就行，而池停了
/// 重试多少次都没用 —— 这时候应该放弃并走关闭路径。两者混成一个类型，
/// 调用方就只能写"重试 N 次然后放弃"这种猜出来的策略。
class NotRunning : public Exception
{
public:
    NotRunning() : Exception("thread pool is not running") {}
};

/// 配置非法（构造时校验失败）。
///
/// 它派生自 Exception（→ std::runtime_error）而【不是】std::invalid_argument。
/// 这是一次有意的取舍：本库的契约是"所有异常都是 Exception 的子类"，这样调用方
/// 一个 catch 能兜住全部。代价是丢掉了"参数错误属于逻辑错误"这层标准库语义 ——
/// 但配置常常来自文件或命令行，并不是程序员的笔误，当成运行时状况也说得通。
class InvalidConfig : public Exception
{
public:
    explicit InvalidConfig(const std::string& detail) : Exception("invalid config: " + detail) {}
};

}  // namespace BThreadPool
