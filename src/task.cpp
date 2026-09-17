#include "bthread_pool/task.h"
#include <exception>
#include <iostream>

namespace BThreadPool
{
/// 执行任务：通过虚调用 invoke()，内部捕获所有异常
void Task::operator()()
{
    if (!ptr_)
    {
        std::cerr << "Task::operator() ptr_ is null, task_id=" << task_id_ << std::endl;
        return;
    }
    try
    {
        ptr_->invoke();
    }
    catch (const std::exception& e)
    {
        std::cerr << "Task::operator() exception: " << e.what() << " task_id=" << task_id_
                  << std::endl;
    }
    catch (...)
    {
        std::cerr << "Task::operator() unknown exception, task_id=" << task_id_ << std::endl;
    }
}

}  // namespace BThreadPool
