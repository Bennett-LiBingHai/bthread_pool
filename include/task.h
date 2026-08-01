#pragma once
#include"priority.h"
#include<cstdint>
#include<chrono>
#include<functional>

//任务类
class Task{
public:
    using Callable=std::function<void()>;//包装的函数类型

    Task()=default;
    Task(uint64_t task_id,Callable callable,Priority priority=Priority::Normal,const std::chrono::steady_clock::time_point& execute_time=std::chrono::steady_clock::now());
    ~Task();
    Task(Task&&) noexcept = default;
    Task& operator=(Task&&) noexcept = default;
    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    //函数调用运算符，执行封装的任务逻辑，内部包裹异常捕获
    void operator()();

    //判断任务是否到达执行时间，用于延迟任务调度判断
    bool is_ready() const noexcept;

    //获取任务优先级
    Priority get_priority() const noexcept;

    //获取任务Id
    uint64_t get_id() const noexcept;
private:
    Priority priority_=Priority::Normal;//任务优先级
    Callable callable_=nullptr;//可调用对象
    uint64_t task_id_=0;//任务Id
    std::chrono::steady_clock::time_point execute_time_=std::chrono::steady_clock::now();//计划执行时间戳
};