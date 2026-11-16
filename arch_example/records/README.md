# Records:已提交事实的解释层

## 语义规则

持久记录的**语义规则**族:

- 归属解析、绑定、校验、timeline 结构、各 channel 的记录形状。
- 它们冷重放可重建、不持运行态。
- 被 context(投影)与 surface(用户视图)消费。
- 依赖方向永远从本层流向消费方,不反向。

## 目录与文件

| 目录/文件 | 职责 |
|---|---|
| `timeline/` | 分支事实:node/branch/safe_point 与派生索引;rewind 是 session 命令,不在此 |
| `binding.py` | 输入归属与绑定解析:input_for_* 家族、input_binding_config、有效配置派生 |
| `validation.py` `candidate.py` `snapshot.py` | 全量与增量校验同源;候选批次的原子发布核对 |
| `request_identity.py` `tool_pairing.py` `branch_integrity.py` | 请求身份、工具配对、分支完整性的原子规则 |
| `turn/` | turn 与 conversation 记录形状(终态竞争、消息位置) |
| `checkpoint/` | workflow 检查点记录(阶段/revision/采用引用) |
| `queue/` | interactive 排队输入(持久业务队列) |
| `schedule/` | loop 轮锚点(每轮独立 submission 边界) |

## 与 storage 的分界

- 物理索引的不可变实现归 `storage/`(JSONL 层)。
- 本层只定义"这些字节意味着什么"。
- 终审依据:提交历史与派生投影分开(timeline-branches spec)。
- 原骨架将 timeline 置于 context 下、turn/checkpoint/queue/schedule 散落 session 与 channel,均归位于此。
