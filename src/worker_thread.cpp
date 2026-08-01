#include"worker_thread.h"
#include"event_count.h"

WorkerThread::WorkerThread(size_t worker_id,
    const ThreadPoolConfig& config,
    MPMCQueue* global_queue,
    std::vector<WorkerThread*>* peers,
    std::atomic<uint64_t>* completed_counter,
    std::atomic<uint64_t>* steal_success,
    std::atomic<uint64_t>* steal_fail,
    EventCount* event)
    :worker_id_{worker_id},config_{config},
    global_queue_{global_queue},peers_{peers},completed_counter_{completed_counter},
    steal_success_{steal_success},steal_fail_{steal_fail},event_{event},
    local_queue_{config.local_queue_capacity},
    steal_round_{worker_id_}
{}

WorkerThread::~WorkerThread(){
    stop();
}

/// 主循环：取任务 → 执行 → 重复
void WorkerThread::run_loop(){
    while(running_){
        //从本地队列拿
        auto task=local_queue_.pop();
        //从全局队列拿
        if(!task.has_value()){
            auto batch = global_queue_->dequeue_batch(config_.batch_size);
            if (!batch.empty()) {
                task = std::move(batch[0]);
                for (size_t i = 1; i < batch.size(); ++i)
                    local_queue_.push(std::move(batch[i]));
            }
        } 
        //从其它队列窃取
        if(!task.has_value()&&config_.enable_work_stealing){
            task = try_steal_from_random();
        }
        ///等待
        if(!task.has_value()){
            wait_for_work();
        }
        else{
            if(task->is_ready()){
                (*task)();
                completed_counter_->fetch_add(1,std::memory_order_release);
                last_active_=std::chrono::steady_clock::now().time_since_epoch().count();
            }
            else{
                local_queue_.push(std::move(*task));
            }
        }
    }
}

/// 启动工作线程（创建 std::thread 并开始 run_loop）
void WorkerThread::start(){
    running_=true;
    thread_=std::thread{&WorkerThread::run_loop, this};
}

/// 停止工作线程（设置停止标志、join）
/// 注意：notify_all 由 ThreadPool::shutdown/shutdown_now 统一调用
void WorkerThread::stop(){
    running_=false;
    if(thread_.joinable()){
        thread_.join();
    }
}

/// 将任务推入本地队列（供子任务优化使用）
/// @return 入队成功返回 true，队列满返回 false
bool WorkerThread::push_task(Task task){
    return local_queue_.push(std::move(task));
}

/// 从本地队列窃取任务（供其他工作线程调用）
/// @return 窃取成功返回任务，队列空返回 nullopt
std::optional<Task> WorkerThread::try_steal(){
    return local_queue_.steal();
}

/// 获取本地队列当前任务数
size_t WorkerThread::queue_size() const{
    return local_queue_.size();
}

/// 获取上一次执行任务的时间点（用于弹性缩容判断空闲时长）
std::chrono::steady_clock::time_point WorkerThread::last_active_time() const{
    return std::chrono::steady_clock::time_point{std::chrono::steady_clock::duration{last_active_}};
}

/// 获取当前线程id
std::thread::id WorkerThread::get_thread_id() const{
    return thread_.get_id();
}

/// 随机从其它线程窃取任务
std::optional<Task> WorkerThread::try_steal_from_random(){
    for(size_t i=0;i<peers_->size();++i){
        steal_round_=(steal_round_+1)%peers_->size();
        if((*peers_)[steal_round_]->get_thread_id() != get_thread_id()){
            auto task=(*peers_)[steal_round_]->try_steal();
            if(task.has_value()){
                steal_success_->fetch_add(1,std::memory_order_release);
                return task;
            }
        }
    }
    steal_fail_->fetch_add(1,std::memory_order_release);
    return std::optional<Task>{std::nullopt};
}

/// 查看是否有任务
bool WorkerThread::has_work() const{
    return !local_queue_.empty() || !global_queue_->empty();
}

/// 等待任务（EventCount 版本，无 mutex）
void WorkerThread::wait_for_work(){
    switch (config_.idle_mode) {
        case IdleMode::LowLatency: {
            // 第一阶段：自旋 500μs
            auto deadline = std::chrono::steady_clock::now()
                        + std::chrono::microseconds(500);
            while (std::chrono::steady_clock::now() < deadline) {
                if (has_work()) return;
                spin_hint();
            }
            // 第二阶段：让步 16 次
            for (int i = 0; i < 16; ++i) {
                std::this_thread::yield();
                if (has_work()) return;
            }
            // 第三阶段：event count 短暂阻塞
            {
                uint32_t gen = event_->prepare_wait();
                if (has_work()) return;  // 双检防丢唤醒
                event_->wait_for(gen, std::chrono::microseconds(100));
            }
            break;
        }

        case IdleMode::Balanced: {
            // 第一阶段：短自旋 100μs
            auto deadline = std::chrono::steady_clock::now()
                        + std::chrono::microseconds(100);
            while (std::chrono::steady_clock::now() < deadline) {
                if (has_work()) return;
                spin_hint();
            }
            // 第二阶段：event count 阻塞
            {
                uint32_t gen = event_->prepare_wait();
                if (has_work()) return;
                event_->wait_for(gen, std::chrono::milliseconds(1));
            }
            break;
        }

        case IdleMode::LowPower: {
            // 不消耗 CPU，直接 event count 阻塞（无限期）
            uint32_t gen = event_->prepare_wait();
            if (has_work()) return;  // 双检确保不丢最终唤醒
            event_->wait(gen);
            break;
        }
    }
}