# Python：模型身份与用量设计

状态：设计草案，未实现。行为与数值见[共同设计](../../docs/design/runtime/17-model-identity-and-usage.md)，实施分别归[模型身份 tasks](../../openspec/changes/use-provider-model-identity/tasks.md)和[统计 tasks](../../openspec/changes/add-token-cache-statistics/tasks.md)。不复制根验收账本，不改当前 native-runtime 的已实现含义。

## Provider/model

`config.py` 用 Python 原生配置入口验证完整模型 key，provider 承接原 endpoint dict 的接入职责。按第一个 `/` 分隔，不 lower/strip/unquote，不保留裸模型或旧 endpoint 兼容形式。目录模型可以有独立 wireModelId，在装配和 session 快照处解析固定。

`core.py` 的角色及原请求分别持有所选完整 key 和锁定接入；`protocol.py` 只读 wire payload。请求持久记录新增 selected key，授权和统计不从模型返回值或当前 `_providers` 猜身份。同 key 配置变更继续按原实现/配置检查阻塞；只读统计不需要当前实现可运行。

## 计量更新

沿既有 JSON 计数使用小型 TypedDict/枚举等本语言适当结构表达五个字段和 finalFields，不为此改写全库数据模型。Python bool 是 int 子类，计数校验必须明确排除 bool；即使 Python int 无固定上限，也遵守共同 9007199254740991 精度边界。

同一合并函数负责临时更新、最终修正、最终值幂等和依赖检查。先构造完整候选再交给原提交路径，不能逐字段原地修改已发布 dict 后才报错。协议按已确认最终 usage 事件声明 finalFields，并映射明确报告的 cacheWrite；有字段不等于它已最终确认。

## asyncio 快照与读取

`_Stored` 在原存储锁内取得固定记录版本及 commitSeq，沿已有快照隔离方式保证聚合不会读到随后修改的 dict。外部授权不持存储锁等待，授权后仍使用捕获版本并复查句柄资格，不把较新 seq 配在旧统计上。

冷读取与文件操作沿现有 asyncio.to_thread/Journal 路径，不额外在事件循环同步扫目录或读取附件。新增纯统计函数只投影归属和计量；不为了基础统计调用现正文来源/工具参数授权逻辑。当前 session 读取权在查询及交付前分别检查，失败不返回已计算结果。

统计扫描整个 session，包括 loop 历史轮；requestId 先定位外部输入/turn/轮次，再限定调查。原 request.selected key、purpose、owner 与 summaryFor 决定分组，不复制父子小计。空值显式序列化为 None→null，分组按 UTF-8 bytes 排序。

## 未来验证

以 asyncio.Event 控制读取授权、计量提交和 close 的次序，覆盖跨等待快照、最终冲突整批拒绝和线程写入后取消 await。用真实临时文件及进程退出检查已保存/未保存计量，不把恢复重放再相加。对照共同数字与 loop/调查/摘要脚本，再执行相关 pytest、sdist→wheel 外部消费；记录到 [validation](validation.md)。本轮没有运行验证。
