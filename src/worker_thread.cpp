#include "worker_thread.h"
#include "event_count.h"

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
    high_queue_{config.local_queue_capacity},
    normal_queue_{config.local_queue_capacity},
    low_queue_{config.local_queue_capacity},
    steal_round_{worker_id_}
{}

WorkerThread::~WorkerThread(){
    stop();
}

// ========== 生命周期 ==========

/// 启动工作线程（创建 std::thread 并开始 run_loop）
void WorkerThread::start(){
    running_=true;
    thread_=std::thread{&WorkerThread::run_loop, this};
}

/// 优雅停止：设 drain 标志 → 设停止标志 → join
/// run_loop 退出循环后会 drain 本地队列中的剩余任务。
/// 注意：notify_all 由 ThreadPool::shutdown/shutdown_now 统一调用
void WorkerThread::stop(){
    drain_on_exit_.store(true,std::memory_order_release);
    running_.store(false,std::memory_order_release);
    if(thread_.joinable()){
        thread_.join();
    }
}

/// 立即停止：不 drain 本地队列，设停止标志 → join
void WorkerThread::stop_now(){
    running_.store(false,std::memory_order_release);
    if(thread_.joinable()){
        thread_.join();
    }
}

/// 请求停止（仅设置标志，不 join 不 drain，供弹性缩容用）
void WorkerThread::request_stop(){
    running_.store(false,std::memory_order_release);
}

// ========== 主循环 ==========

/// 主循环：取任务 → 执行 → 重复
void WorkerThread::run_loop(){
    while(running_.load(std::memory_order_acquire)){
        auto task=fetch_task();
        if(task.has_value()){
            is_executing_.store(true,std::memory_order_release);
            (*task)();
            completed_counter_->fetch_add(1,std::memory_order_release);
            last_active_.store(
                std::chrono::steady_clock::now().time_since_epoch().count(),
                std::memory_order_release);
            is_executing_.store(false,std::memory_order_release);
        }else{
            wait_for_work();
        }
    }

    // M5: 优雅停止时 drain 本地队列中的剩余任务
    if(drain_on_exit_.load(std::memory_order_acquire)){
        while(true){
            auto task=pop_any_local();
            if(!task.has_value()) break;
            (*task)();
            completed_counter_->fetch_add(1,std::memory_order_release);
        }
    }
}

// ========== 核心调度：按优先级取任务 ==========

/// 按优先级取任务（核心调度逻辑）
std::optional<Task> WorkerThread::fetch_task(){
    // 1. 防饥饿：每 STARVATION_INTERVAL 次高优后，强制优先检查低优
    //    即使高优队列非空也检查，防止低优任务无限等待
    if(starvation_counter_>=STARVATION_INTERVAL){
        auto task=low_queue_.pop();
        if(task.has_value()){
            starvation_counter_=0;
            return task;
        }
    }

    // 2. 高优队列
    auto task=high_queue_.pop();
    if(task.has_value()){
        starvation_counter_++;
        return task;
    }

    // 3. 普通队列
    task=normal_queue_.pop();
    if(task.has_value()) return task;

    // 4. 低优队列（正常路径，非饥饿强制时）
    task=low_queue_.pop();
    if(task.has_value()) return task;

    // 5. 全局队列批量拉取，按优先级分发
    auto batch=global_queue_->dequeue_batch(config_.batch_size);
    if(!batch.empty()){
        distribute_batch(std::move(batch));
        return pop_any_local();
    }

    // 6. 按优先级窃取
    if(config_.enable_work_stealing){
        return steal_by_priority();
    }

    return std::nullopt;
}

// ========== 批量分发 ==========

/// 将批量任务按优先级分发到三个本地队列
void WorkerThread::distribute_batch(std::vector<Task> batch){
    for(auto& t:batch){
        switch(t.get_priority()){
        case Priority::High:
            if(!high_queue_.push(std::move(t))){
                global_queue_->enqueue(std::move(t)); // 队列满则回退全局
            }
            break;
        case Priority::Normal:
            if(!normal_queue_.push(std::move(t))){
                global_queue_->enqueue(std::move(t));
            }
            break;
        case Priority::Low:
            if(!low_queue_.push(std::move(t))){
                global_queue_->enqueue(std::move(t));
            }
            break;
        }
    }
}

/// 从任意本地队列弹出一个任务
std::optional<Task> WorkerThread::pop_any_local(){
    auto t=high_queue_.pop();
    if(t) return t;
    t=normal_queue_.pop();
    if(t) return t;
    return low_queue_.pop();
}

// ========== 优先级窃取 ==========

/// 按优先级从其他线程窃取（高→普通→低，跨所有 peer）
std::optional<Task> WorkerThread::steal_by_priority(){
    const size_t n=peers_->size();
    if(n<=1) return std::nullopt;

    // 第一轮：所有 peer 的高优队列
    for(size_t i=0;i<n;++i){
        steal_round_=(steal_round_+1)%n;
        auto peer=(*peers_)[steal_round_];
        if(peer->get_thread_id()==get_thread_id()) continue;
        auto t=peer->try_steal_high();
        if(t.has_value()){
            steal_success_->fetch_add(1,std::memory_order_release);
            return t;
        }
    }

    // 第二轮：所有 peer 的普通队列
    for(size_t i=0;i<n;++i){
        steal_round_=(steal_round_+1)%n;
        auto peer=(*peers_)[steal_round_];
        if(peer->get_thread_id()==get_thread_id()) continue;
        auto t=peer->try_steal_normal();
        if(t.has_value()){
            steal_success_->fetch_add(1,std::memory_order_release);
            return t;
        }
    }

    // 第三轮：所有 peer 的低优队列
    for(size_t i=0;i<n;++i){
        steal_round_=(steal_round_+1)%n;
        auto peer=(*peers_)[steal_round_];
        if(peer->get_thread_id()==get_thread_id()) continue;
        auto t=peer->try_steal_low();
        if(t.has_value()){
            steal_success_->fetch_add(1,std::memory_order_release);
            return t;
        }
    }

    steal_fail_->fetch_add(1,std::memory_order_release);
    return std::nullopt;
}

// ========== 按优先级推入本地队列 ==========

/// 将任务推入对应优先级的本地队列（供子任务优化使用）
bool WorkerThread::push_task(Task task){
    switch(task.get_priority()){
    case Priority::High:   return high_queue_.push(std::move(task));
    case Priority::Normal: return normal_queue_.push(std::move(task));
    case Priority::Low:    return low_queue_.push(std::move(task));
    }
    return false;
}

// ========== 窃取接口 ==========

/// 从本地队列窃取任务，按高→普通→低优先级尝试
std::optional<Task> WorkerThread::try_steal(){
    auto t=high_queue_.steal();
    if(t) return t;
    t=normal_queue_.steal();
    if(t) return t;
    return low_queue_.steal();
}

/// 从高优队列窃取（供 steal_by_priority 调用）
std::optional<Task> WorkerThread::try_steal_high(){
    return high_queue_.steal();
}

/// 从普通队列窃取（供 steal_by_priority 调用）
std::optional<Task> WorkerThread::try_steal_normal(){
    return normal_queue_.steal();
}

/// 从低优队列窃取（供 steal_by_priority 调用）
std::optional<Task> WorkerThread::try_steal_low(){
    return low_queue_.steal();
}

// ========== 查询 ==========

/// 获取本地三个队列的任务总数
size_t WorkerThread::queue_size() const{
    return high_queue_.size()+normal_queue_.size()+low_queue_.size();
}

/// 获取上一次执行任务的时间点（用于弹性缩容判断空闲时长）
std::chrono::steady_clock::time_point WorkerThread::last_active_time() const{
    return std::chrono::steady_clock::time_point{
        std::chrono::steady_clock::duration{last_active_.load(std::memory_order_acquire)}};
}

/// 空闲时长（正在执行中返回 0）
std::chrono::milliseconds WorkerThread::idle_duration() const{
    if(is_executing_.load(std::memory_order_acquire)){
        return std::chrono::milliseconds{0};
    }
    auto now=std::chrono::steady_clock::now().time_since_epoch().count();
    auto last=last_active_.load(std::memory_order_acquire);
    return std::chrono::milliseconds{
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::duration{now-last}).count()};
}

/// 是否正在执行任务
bool WorkerThread::is_executing() const noexcept{
    return is_executing_.load(std::memory_order_acquire);
}

/// 获取当前线程id
std::thread::id WorkerThread::get_thread_id() const{
    return thread_.get_id();
}

/// 查看是否有任务（三个本地队列 + 全局队列）
bool WorkerThread::has_work() const{
    return !high_queue_.empty()||!normal_queue_.empty()
        ||!low_queue_.empty()||!global_queue_->empty();
}

// ========== 等待（与 M4 相同，使用 EventCount）==========

/// 等待任务（EventCount 版本，无 mutex）
void WorkerThread::wait_for_work(){
    switch(config_.idle_mode){
        case IdleMode::LowLatency:{
            // 第一阶段：自旋 500μs
            auto deadline=std::chrono::steady_clock::now()
                        +std::chrono::microseconds(500);
            while(std::chrono::steady_clock::now()<deadline){
                if(has_work()) return;
                spin_hint();
            }
            // 第二阶段：让步 16 次
            for(int i=0;i<16;++i){
                std::this_thread::yield();
                if(has_work()) return;
            }
            // 第三阶段：event count 短暂阻塞
            {
                uint32_t gen=event_->prepare_wait();
                if(has_work()) return;  // 双检防丢唤醒
                event_->wait_for(gen,std::chrono::microseconds(100));
            }
            break;
        }

        case IdleMode::Balanced:{
            // 第一阶段：短自旋 100μs
            auto deadline=std::chrono::steady_clock::now()
                        +std::chrono::microseconds(100);
            while(std::chrono::steady_clock::now()<deadline){
                if(has_work()) return;
                spin_hint();
            }
            // 第二阶段：event count 阻塞
            {
                uint32_t gen=event_->prepare_wait();
                if(has_work()) return;
                event_->wait_for(gen,std::chrono::milliseconds(1));
            }
            break;
        }

        case IdleMode::LowPower:{
            // 不消耗 CPU，直接 event count 阻塞（无限期）
            uint32_t gen=event_->prepare_wait();
            if(has_work()) return;  // 双检确保不丢最终唤醒
            event_->wait(gen);
            break;
        }
    }
}
