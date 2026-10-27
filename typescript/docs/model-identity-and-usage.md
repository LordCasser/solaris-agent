# TypeScript：模型身份与用量设计

状态：仅设计，未实现。共同设计见[第 17 章](../../docs/design/runtime/17-model-identity-and-usage.md)；[模型身份 tasks](../../openspec/changes/use-provider-model-identity/tasks.md)与[统计 tasks](../../openspec/changes/add-token-cache-statistics/tasks.md)分别记账。当前 native-runtime spec 不提前修改为已交付。

## Provider/model

`types.ts` 的模型选择改成完整目录 key。provider 承接 Endpoint 的现有接入配置；`channel.ts` 在装配时验证唯一 provider/model，并将 wireModelId 缺省值解析一次。`core.ts` 只保留一份 provider/模型索引，不保留 endpoints 别名表或动态默认回退。

冻结 role/generation 配置和请求记录必须区分 selected key 与 wireModelId。`session-records.ts` 的 Request 增加所选 key 的固定引用，`history.ts` 的 StoredPayload 继续保存实际 wire model，不从 payload.model 反查目录。授权使用原 key；`protocol.ts` 只负责发送锁定 wire 字段。实际 SDK 类型和接口名按结构类型惯例调整，所有示例/外部消费者同批迁移，不为旧 ModelRef 形态写兼容解析器。

新记录校验只覆盖本次新增关系：所选 key 对应原锁定模型，wire payload 与其映射一致，旧冻结请求不得被改写。恢复沿原实现/配置比对，不只比较字符串 key。历史读取不依赖当前 provider Map 能解析该 key。

## 数值与确认

保留五个可选数值的 Usage，并用有限字段联合表达 finalFields。在原 attempt 候选构造函数中合并观测与确认：省略不删除，最终重报不得降级或冲突，整个事件校验后同批保存。避免在采样循环、协议和记录重放分别复制不同的合并算法；protocol 决定哪些值为最终，记录层验证声明与已保存事实相容。

Chat Completions 明确识别协议最终 usage 帧，映射 cache_write_tokens，并只确认该帧实际报告的字段。不能以 input/output 碰巧存在替代最终帧判断，也不能因流后续错误清除此前已确认计量。JSON number 继续用 Number.isSafeInteger；聚合每次加法也检查精度，不能只检查单个值。

## 只读统计

用一个内部纯投影模块计算 Metric、缓存共同样本和两个分组，输入为已捕获的 ReadonlyMap/commitSeq。Session 方法与 HTTP 适配器复用它，响应边界才序列化 null；不把 undefined 丢字段造成另两语言形态不一致。

范围解析基于完整 Journal 记录，loop 所有 `l:<submissionId>:` 区域各读一次；请求原 key 和 owner 决定归属，不能使用只代表活动轮的 records getter。调查必须在 requestId 所属 submission 内定位；摘要按 summaryFor 找到固定业务范围。interactive 输入按已纳入 turn 关联，不能将 queued 输入归到当前模型请求。

快照与 seq 在同一 Journal 边界取得，授权 await 后仍聚合同一快照。基础统计使用 session 所有权/读取检查，不调用会解引用 evidence、工具参数和来源的正文 read 路径；不额外读附件、不生成模型消息。读取前及交付前核对当前权限和句柄关闭资格。byModel/byPurpose 按 UTF-8 字节排序，不靠 localeCompare。

## 未来验证

模型 change 验证两个 key/同 wire、含斜线模型、配置漂移、撤权与摘要/重试。统计 change 验证 null/0、逐字段 final、最终修正、冲突事件原子拒绝、JSONL 半行/完整行恢复、授权等待新提交、loop 多轮同名调查和安全整数边界。还需相关回归、类型检查与实际 tarball 源码外消费，证据写 [development](development.md)。本轮未运行这些测试。
