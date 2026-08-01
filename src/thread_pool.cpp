#include"thread_pool.h"

/// 使用配置构造线程池，自动创建工作线程并启动。
ThreadPool::ThreadPool(const ThreadPoolConfig& config)
:config_{config},global_queue_{config.queue_capacity}
{
    create_workers();
    running_=true;
    for(auto& worker:workers_){
        worker->start();
    }
}


ThreadPool::~ThreadPool(){
    if(running_.load(std::memory_order_acquire)){
        shutdown();
    }
}

/// 创建工作线程
void ThreadPool::create_workers(){
    for(int i=1;i<=config_.core_threads;++i){
        workers_.emplace_back(std::make_unique<WorkerThread>(
            i,config_,&global_queue_,&worker_ptrs_,&total_completed_,&steal_success_count_,&steal_fail_count_,&event_
        ));
        worker_ptrs_.emplace_back(workers_.back().get());
    }
}

/// 优雅关闭：等待所有已提交任务完成后退出。
void ThreadPool::shutdown(){
    running_.store(false,std::memory_order_release);
    event_.notify_all();
    for(auto& worker:workers_){
        worker->stop();
    }
}

/// 立即关闭：丢弃未执行任务，强制停止所有工作线程。
void ThreadPool::shutdown_now(){
    running_.store(false,std::memory_order_release);
    event_.notify_all();
    for(auto& worker:workers_){
        worker->stop();
    }
}

/// 查询线程池是否正在运行。
bool ThreadPool::is_running() const noexcept{
    return running_.load(std::memory_order_acquire);
}

/// 获取运行时统计快照。
ThreadPoolStats ThreadPool::get_stats() const{
    return ThreadPoolStats{
        total_submitted_.load(std::memory_order_acquire),
        total_completed_.load(std::memory_order_acquire),
        total_rejected_.load(std::memory_order_acquire),
        steal_success_count_.load(std::memory_order_acquire),
        steal_fail_count_.load(std::memory_order_acquire),
        global_queue_.size(),workers_.size(),workers_.size()
    };
}

/// 将任务推入当前工作线程的本地队列；若不在工作线程上下文中则入全局队列。
/// @param task 待入队任务
void ThreadPool::enqueue_task(Task task){
    auto cwi=current_worker_index();
    if(!cwi.has_value()||!workers_[*cwi]->push_task(std::move(task))){
        global_queue_.enqueue(std::move(task));
    }
}

/// 尝试获取当前执行线程对应的工作线程索引。
/// @return 如果当前线程是工作线程则返回其索引，否则返回 nullopt
std::optional<size_t> ThreadPool::current_worker_index() const{
    auto current_tid=std::this_thread::get_id();
    for(int i=0;i<workers_.size();++i){
        if(workers_[i]->get_thread_id()==current_tid){
            return i;
        }
    }
    return std::nullopt;
}