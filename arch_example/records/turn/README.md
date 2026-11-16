# 持久 turn 记录

## 职责

- [turn.py](turn.py) 表达原 conversation、输入归属、请求/工具位置及终态的持久形状。
- 核心 conversation/turn 负责当前推进和有效性判断。
- 此处没有 worker、许可或另一份 Journal。
- 同一个事实在热提交和冷重放中须满足同样约束。
