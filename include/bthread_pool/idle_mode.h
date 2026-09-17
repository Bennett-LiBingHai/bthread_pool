#pragma once

namespace BThreadPool
{
//无任务时空闲模式
enum class IdleMode
{
    Balanced,  //平衡模式：短时自旋 → 阻塞等待，默认配置，兼顾吞吐与CPU占用
    LowLatency,  //低延迟模式：忙等自旋（~10μs）→ 让步(yield) → 阻塞等待，适合延迟敏感场景
    LowPower     //低功耗模式：直接阻塞等待，适合后台低优先级任务
};

}  // namespace BThreadPool
