# 集成边界

原目录的任务文件已保存为可恢复快照 `ef00e789`，main 先快进到 `b99968f`，再以共同祖先 `e27bccc` 合并并行实现。保留模型身份分支的已验收冻结校验、数字合并、基础读取与物理分支事实，再加入委派角色、ask/send 和父子生命周期。

统计继续从一次固定快照的唯一 requestRef/attempt 集合投影。用途来自原请求；ask 使用目标角色的锁定模型，发送方 conversation 决定归属。workflow/loop 只接受程序调查实际返回的根 ref，并沿既有冻结父关系选取监督子树；interactive 仍只提供 session/input 用量范围。父关系的内部编码由各语言决定，不能要求旧 child 的父项仍处于当前活动 turn。

实现与证据见 [TypeScript](../../../../typescript/docs/model-identity-and-usage.md)、[Python](../../../../python/docs/model-identity-and-usage.md)、[Rust](../../../../rust/docs/model-identity-and-usage.md) 及[共同 runner](../../../../scripts/check-delegation-contract.py)。新增交互反例覆盖 child turn、ask target/sender 分离、内部 ref 拒绝、rewind 到初始点、冷打开与当前基础读取授权。其它独立审计发现按原工程原则分开处理。
