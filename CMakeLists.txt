cmake_minimum_required(VERSION 3.20)

project(
    thread_pool
    VERSION 1.0.0
    LANGUAGES CXX C
)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# 导出 compile_commands.json，供 clang-tidy / clangd / pre-commit 使用
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# file(GLOB_RECURSE SRC_FILES ${CMAKE_SOURCE_DIR}/src/*.cpp)
set(SRC_FILES
    ${CMAKE_SOURCE_DIR}/src/task.cpp
    ${CMAKE_SOURCE_DIR}/src/work_stealing_queue.cpp
    ${CMAKE_SOURCE_DIR}/src/mpmc_queue.cpp
    ${CMAKE_SOURCE_DIR}/src/event_count.cpp
    ${CMAKE_SOURCE_DIR}/src/worker_thread.cpp
    ${CMAKE_SOURCE_DIR}/src/thread_pool.cpp
    ${CMAKE_SOURCE_DIR}/src/time_wheel.cpp
)

add_library(thread_pool STATIC ${SRC_FILES})

target_include_directories(thread_pool PUBLIC ${CMAKE_SOURCE_DIR}/include)
find_package(Threads REQUIRED)
target_link_libraries(thread_pool PUBLIC Threads::Threads)



# ---------- 测试 ----------
option(BUILD_TESTS "Build unit tests" ON)

if(BUILD_TESTS)
    enable_testing()
    find_package(GTest REQUIRED)

    # Task 测试
    add_executable(test_task ${CMAKE_SOURCE_DIR}/test/task_test.cpp)
    target_link_libraries(test_task thread_pool GTest::GTest GTest::Main)
    add_test(NAME task COMMAND test_task)

    # MPMCQueue 测试
    add_executable(test_mpmc_queue ${CMAKE_SOURCE_DIR}/test/mpmc_queue_test.cpp)
    target_link_libraries(test_mpmc_queue thread_pool GTest::GTest GTest::Main)
    add_test(NAME mpmc_queue COMMAND test_mpmc_queue)

    # WorkStealingQueue 测试
    add_executable(test_ws_queue ${CMAKE_SOURCE_DIR}/test/work_stealing_queue_test.cpp)
    target_link_libraries(test_ws_queue thread_pool GTest::GTest GTest::Main)
    add_test(NAME ws_queue COMMAND test_ws_queue)

    # EventCount 测试
    add_executable(test_event_count ${CMAKE_SOURCE_DIR}/test/event_count_test.cpp)
    target_link_libraries(test_event_count thread_pool GTest::GTest GTest::Main)
    add_test(NAME event_count COMMAND test_event_count)

    # TimeWheel 测试
    add_executable(test_time_wheel ${CMAKE_SOURCE_DIR}/test/time_wheel_test.cpp)
    target_link_libraries(test_time_wheel thread_pool GTest::GTest GTest::Main)
    add_test(NAME time_wheel COMMAND test_time_wheel)

    # ThreadPool 集成测试（M5：优先级调度、防饥饿、延迟任务、停止行为）
    add_executable(test_thread_pool ${CMAKE_SOURCE_DIR}/test/thread_pool_test.cpp)
    target_link_libraries(test_thread_pool thread_pool GTest::GTest GTest::Main)
    add_test(NAME thread_pool COMMAND test_thread_pool)

    # ThreadPool 性能 benchmark（非测试，手动运行）
    add_executable(bench_thread_pool ${CMAKE_SOURCE_DIR}/test/thread_pool_benchmark.cpp)
    target_link_libraries(bench_thread_pool thread_pool Threads::Threads)
endif()
