#include"task.h"
#include<exception>
#include<iostream>

Task::Task(uint64_t task_id,Callable callable,Priority priority,const std::chrono::steady_clock::time_point& execute_time)
:task_id_{task_id},callable_{std::move(callable)},priority_{priority},execute_time_{std::move(execute_time)}
{
}

Task::~Task(){
}


//函数调用运算符，执行封装的任务逻辑，内部包裹异常捕获
void Task::operator()(){
    try{
        callable_();
    }catch(...){
        std::cerr<<"Task::operator() 存在未捕获异常"<<std::endl;
    }
}

//判断任务是否到达执行时间，用于延迟任务调度判断
bool Task::is_ready() const noexcept{
    return std::chrono::steady_clock::now()>=execute_time_;
}

//获取任务优先级
Priority Task::get_priority() const noexcept{
    return priority_;
}

//获取任务Id
uint64_t Task::get_id() const noexcept{
    return task_id_;
}