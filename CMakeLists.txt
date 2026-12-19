cmake_minimum_required(VERSION 3.20)

project(
    bthread_pool
    VERSION 1.0.0
    DESCRIPTION "多优先级、工作窃取、弹性扩缩容的 C++20 线程池"
    LANGUAGES CXX C
)

set(CMAKE_CXX_EXTENSIONS OFF)

# 导出 compile_commands.json，供 clang-tidy / clangd / pre-commit 使用
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

# 本工程既可作为顶层项目构建，也可被 add_subdirectory 引入
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(BTHREAD_POOL_IS_TOP_LEVEL ON)
else()
    set(BTHREAD_POOL_IS_TOP_LEVEL OFF)
endif()

# ---------- 库 ----------

set(SRC_FILES
    ${CMAKE_CURRENT_SOURCE_DIR}/src/task.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/src/work_stealing_queue.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/src/mpmc_queue.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/src/event_count.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/src/worker_thread.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/src/thread_pool.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/src/time_wheel.cpp
)

add_library(bthread_pool STATIC ${SRC_FILES})

target_compile_features(bthread_pool PUBLIC cxx_std_20)

# 命名空间目标名：使用者的 target_link_libraries(... bthread_pool::bthread_pool)
# 与 install(EXPORT) 导出的名字一致，两种用法写法统一。
add_library(bthread_pool::bthread_pool ALIAS bthread_pool)

# 头文件装在 <prefix>/include/bthread_pool/ 下，因此对外包含写法是
#   #include "bthread_pool/thread_pool.h"
target_include_directories(
    bthread_pool
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

find_package(Threads REQUIRED)
target_link_libraries(bthread_pool PUBLIC Threads::Threads)

# ---------- 安装与导出（供 find_package(bthread_pool) 使用） ----------

#安装生成的库文件或可执行文件,并加入bthread_poolTargets导出集合
install(
    TARGETS bthread_pool
    EXPORT bthread_poolTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)

#安装头文件
install(DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})

#将导出集合生成为bthread_poolTargets.cmake并安装
install(
    EXPORT bthread_poolTargets
    FILE bthread_poolTargets.cmake
    NAMESPACE bthread_pool::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/bthread_pool
)

#创建bthread_poolConfig.cmake
configure_package_config_file(
    ${CMAKE_CURRENT_SOURCE_DIR}/cmake/bthread_poolConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/bthread_poolConfig.cmake
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/bthread_pool
)

#创建bthread_poolConfigVersion.cmake
write_basic_package_version_file(
    ${CMAKE_CURRENT_BINARY_DIR}/bthread_poolConfigVersion.cmake
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)

#安装bthread_poolConfig.cmake和bthread_poolConfigVersion.cmake
install(
    FILES
        ${CMAKE_CURRENT_BINARY_DIR}/bthread_poolConfig.cmake
        ${CMAKE_CURRENT_BINARY_DIR}/bthread_poolConfigVersion.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/bthread_pool
)

# ---------- 卸载 ----------
# 用法：cmake --build <build-dir> --target uninstall
#
# 卸载依据是 install_manifest.txt（由 cmake --install 写出，每次安装覆盖），
# 所以它只能卸载"当前构建目录最后一次安装"的内容，且丢失 build/ 目录后即失效
# —— 那种情况下请按 <prefix>/include/bthread_pool、<prefix>/lib/libbthread_pool.a、
# <prefix>/lib/cmake/bthread_pool 这三处手动清理。
if(NOT TARGET uninstall)
    #生成cmake_uninstall.cmake
    configure_file(
        ${CMAKE_CURRENT_SOURCE_DIR}/cmake/cmake_uninstall.cmake.in
        ${CMAKE_CURRENT_BINARY_DIR}/cmake_uninstall.cmake
        @ONLY
    )

    #执行卸载
    add_custom_target(
        uninstall
        COMMAND ${CMAKE_COMMAND} -P ${CMAKE_CURRENT_BINARY_DIR}/cmake_uninstall.cmake
        COMMENT "Uninstalling bthread_pool"
        VERBATIM
    )
endif()

# ---------- 测试 ----------
# 默认只在作为顶层项目时构建：被 add_subdirectory 引入时不该强制依赖 GTest
option(BUILD_TESTS "Build unit tests" ${BTHREAD_POOL_IS_TOP_LEVEL})

if(BUILD_TESTS)
    enable_testing()
    find_package(GTest REQUIRED)

    # Task 测试
    add_executable(test_task ${CMAKE_CURRENT_SOURCE_DIR}/test/task_test.cpp)
    target_link_libraries(test_task bthread_pool::bthread_pool GTest::GTest GTest::Main)
    add_test(NAME task COMMAND test_task)

    # MPMCQueue 测试
    add_executable(test_mpmc_queue ${CMAKE_CURRENT_SOURCE_DIR}/test/mpmc_queue_test.cpp)
    target_link_libraries(test_mpmc_queue bthread_pool::bthread_pool GTest::GTest GTest::Main)
    add_test(NAME mpmc_queue COMMAND test_mpmc_queue)

    # WorkStealingQueue 测试
    add_executable(test_ws_queue ${CMAKE_CURRENT_SOURCE_DIR}/test/work_stealing_queue_test.cpp)
    target_link_libraries(test_ws_queue bthread_pool::bthread_pool GTest::GTest GTest::Main)
    add_test(NAME ws_queue COMMAND test_ws_queue)

    # EventCount 测试
    add_executable(test_event_count ${CMAKE_CURRENT_SOURCE_DIR}/test/event_count_test.cpp)
    target_link_libraries(test_event_count bthread_pool::bthread_pool GTest::GTest GTest::Main)
    add_test(NAME event_count COMMAND test_event_count)

    # TimeWheel 测试
    add_executable(test_time_wheel ${CMAKE_CURRENT_SOURCE_DIR}/test/time_wheel_test.cpp)
    target_link_libraries(test_time_wheel bthread_pool::bthread_pool GTest::GTest GTest::Main)
    add_test(NAME time_wheel COMMAND test_time_wheel)

    # ThreadPool 集成测试（M5：优先级调度、防饥饿、延迟任务、停止行为）
    add_executable(test_thread_pool ${CMAKE_CURRENT_SOURCE_DIR}/test/thread_pool_test.cpp)
    target_link_libraries(test_thread_pool bthread_pool::bthread_pool GTest::GTest GTest::Main)
    add_test(NAME thread_pool COMMAND test_thread_pool)

    # ThreadPool 性能 benchmark（非测试，手动运行）
    add_executable(bench_thread_pool ${CMAKE_CURRENT_SOURCE_DIR}/test/thread_pool_benchmark.cpp)
    target_link_libraries(bench_thread_pool bthread_pool::bthread_pool Threads::Threads)

    # 对比 benchmark：bthread_pool vs Boost.Asio thread_pool（未找到 Boost 时跳过）
    # 头文件可放本地 lib/（已 gitignore）或系统安装（Ubuntu: sudo apt-get install libboost-dev）
    find_path(BOOST_INCLUDE_DIR boost/asio/thread_pool.hpp PATHS ${CMAKE_CURRENT_SOURCE_DIR}/lib)
    if(BOOST_INCLUDE_DIR)
        add_executable(bench_compare_pools ${CMAKE_CURRENT_SOURCE_DIR}/test/compare_pools_benchmark.cpp)
        target_link_libraries(bench_compare_pools bthread_pool::bthread_pool Threads::Threads)
        target_include_directories(bench_compare_pools PRIVATE ${BOOST_INCLUDE_DIR})
    else()
        message(STATUS "Boost.Asio not found, skip bench_compare_pools")
    endif()
endif()
