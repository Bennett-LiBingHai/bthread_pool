#include "task.h"
#include <gtest/gtest.h>
#include <stdexcept>

// ============================================================
// 构造与执行
// ============================================================

TEST(TaskTest, ConstructAndExecute) {
    int value = 0;
    Task task(1, [&value] { value = 42; });
    EXPECT_EQ(task.get_id(), 1);
    task();
    EXPECT_EQ(value, 42);
}

TEST(TaskTest, ExecuteWithCapturedResult) {
    int result = 0;
    Task task(2, [&result] { result = 100; });
    task();
    EXPECT_EQ(result, 100);
}

// ============================================================
// 优先级
// ============================================================

TEST(TaskTest, DefaultPriority) {
    Task task(1, [] {});
    EXPECT_EQ(task.get_priority(), Priority::Normal);
}

TEST(TaskTest, ExplicitPriority) {
    Task high(1, [] {}, Priority::High);
    EXPECT_EQ(high.get_priority(), Priority::High);

    Task low(2, [] {}, Priority::Low);
    EXPECT_EQ(low.get_priority(), Priority::Low);
}

// ============================================================
// 移动语义
// ============================================================

TEST(TaskTest, MoveConstruct) {
    int value = 0;
    Task a(1, [&value] { value = 99; });
    Task b(std::move(a));
    b();
    EXPECT_EQ(value, 99);
}

TEST(TaskTest, MoveAssign) {
    int v1 = 0, v2 = 0;
    Task a(1, [&v1] { v1 = 1; });
    Task b(2, [&v2] { v2 = 2; });
    a = std::move(b);
    a();
    EXPECT_EQ(v2, 2);
}

// ============================================================
// 延迟就绪检查
// ============================================================

TEST(TaskTest, IsReadyDefault) {
    Task task(1, [] {});
    EXPECT_TRUE(task.is_ready());
}

TEST(TaskTest, IsReadyFutureTime) {
    auto future = std::chrono::steady_clock::now() + std::chrono::hours(24);
    Task task(1, [] {}, Priority::Normal, future);
    EXPECT_FALSE(task.is_ready());
}

TEST(TaskTest, IsReadyPastTime) {
    auto past = std::chrono::steady_clock::now() - std::chrono::hours(1);
    Task task(1, [] {}, Priority::Normal, past);
    EXPECT_TRUE(task.is_ready());
}

// ============================================================
// 异常安全
// ============================================================

TEST(TaskTest, ExceptionDoesNotEscape) {
    Task task(1, [] { throw std::runtime_error("boom"); });
    EXPECT_NO_THROW(task());
}

TEST(TaskTest, NormalTaskAfterException) {
    int value = 0;
    Task bad(1, [] { throw std::runtime_error("boom"); });
    Task good(2, [&value] { value = 77; });

    bad();
    good();
    EXPECT_EQ(value, 77);
}
