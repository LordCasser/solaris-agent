# Rust：模型身份与用量

状态：本地实现。共同合同见[第 17 章](../../docs/design/runtime/17-model-identity-and-usage.md)，分别由[模型身份](../openspec/changes/archive/2026-10-27-use-provider-model-identity/tasks.md)与[用量统计](../openspec/changes/archive/2026-10-27-add-token-cache-statistics/tasks.md)记账，最终共同验收由根任务完成。初始整体、crate 和 schema 仍为 0.1.0。

## 单一目录与冻结请求

`ServerOptions.providers` 是唯一接入目录；角色和 generation 的 `model` 为完整 `providerId/modelId` 字符串。按第一个 `/` 分割，provider id 非空且不含 `/`，剩余 model id 原样匹配，不采用裸名、显示名、响应别名或当前默认项。没有 ModelKey 包装类型、双注册表或 endpoints 兼容入口。

锁定 role 保存原 provider 的协议、地址、认证引用、模型能力及 wire 映射。目录项可声明 `wireModelId`，缺省为目录 id。每个 request 的 `model` 固定 selected key，`payload.model` 固定 wire 值；`Protocol::stream` 接收 `{provider,payload,secret}`，授权 `access.model` 使用完整 key。summary 继承原 selected key，attempt 继续引用原 requestRef。

Journal 完整/写集/cold 校验要求每条 request 都有 requestRef、model、owner 和实际 purpose，不能为无 attempt 的坏 request 返回空统计。请求出生身份、owner、purpose、summaryFor 与 payload 不可改写。恢复仍核对完整原 provider 配置和 implementation hash；同 key 更改 wire/地址/认证引用会阻塞原执行。历史读取不解析当前目录，不补造旧日志的 selected 身份。

## Attempt 与字段确认

复用私有 `Attempt`，`final_fields` 映射为持久/协议 `finalFields`，替代 usageFinal。五个计数分别为 input、output、cacheRead、cacheWrite、reasoning；缺失仍未知。边界复用 `safe_integer` 按数值接受有限非负安全整数，JSON `1.0` 与 `1` 都规范保存为 u64；小数、负数、bool、超精度数和未知计量字段拒绝。顶层未知扩展仍与 Attempt 原形状一起保存。

事件先构造完整候选，合并本事件观测及确认，检查最终分项依赖后一次采用；省略字段不删除旧值，也不按事件累加或取最大值。finalFields 按集合处理，重复不双计；已确认字段只能相同值重报，后续缺省确认不降级。非法事件返回 invalid-usage，任何夹带字段均不采用；结果失败、取消或断流仍保留此前已提交确认。

Chat Completions 映射 prompt/completion 总量、cached_tokens、cache_write_tokens 与 reasoning_tokens。合法 usage object 和空 choices 表示最终 usage 块，只确认本帧实际字段；非空 choices 仅临时，不要求此前已见 finish_reason，也不因 DONE/result 或业务 completed 升级计量。

## 只读统计与归属

crate root 导出 `UsageOptions`，使用 `Session::usage(UsageOptions)`；HTTP 为 `GET /channels/{channel}/sessions/{sessionId}/usage`，只接受 requestId、investigationRef。调查使用 `investigate` 返回的实际公开 ref，并同时绑定原 requestId，不增加局部 key 别名或 branch 查询维度。

查询捕获同一锁内的完整 `Records` Arc、commitSeq 与观察代际，锁外投影 Metric、cache、byModel 和 byPurpose。Rust 原 Journal 保留全部物理分支和 loop 轮次，无需新增事实索引或累计账本。requestRef 解析原请求的 selected key、owner、purpose；summaryFor 解析其原业务归属。输入范围按原外部 submission 或主 turn 纳入，interactive child 的独立 turn 不另起输入；ask 使用目标 role 的 selected key，但执行归属保留发送方 conversation/submission。workflow/loop 的实际根调查 ref 沿保存的 parent key/turnId 纳入监督后代；interactive 及 child 内部 key/id 均不作为调查查询入口。输入/调查直接筛选唯一 attempt 集合，父级不再加子小计，未纳入输入为空范围。

求和使用 checked_add 并限制共同安全整数；超出上限返回 usage-overflow，不舍入或饱和。分组按 UTF-8 字节序，缺失值显式 null。缓存命中率只使用最终 input/cacheRead 的共同样本；缺报的 900 输入不会稀释已知 100/90 的 90% 命中率，其覆盖率仍明确为 50% attempt、10% input。

公开 open_session 的 read 只返回句柄并检查主体/所有权和基础 read（sources 为空、不带 model）；view、messages、tool facts 仍各自重新核对正文来源。HTTP 正常 open 预检后，usage 自身捕获快照，再基础授权、投影、基础授权与关闭代际复核。查询不修尾、不 resume、不加载附件或凭证；目录/实现/正文不可执行时仍可交付获准数字。

## 验证入口

`tests/model_identity.rs` 覆盖同 wire 的多个 key、精确查找、配置漂移、基础 read、HTTP 错误、快照/撤权/关闭、非法事件与断流、真实 loop 两轮同局部 scan 的公开 ref 隔离。`usage.rs` 的纯函数测试覆盖数字、空/未知/零、缓存覆盖、溢出与 summary 归属。Journal 对照验证必需 request 字段、冻结归属、最终值与坏中间行；owned guard 用例保存真实 usage 后丢回执并等待 close。`tests/delegation.rs` 另验证父子问答计量、根调查整树范围、child ref 拒绝、rewind 至无 turn 的 interactive 起点后保留旧消耗，以及新输入隔离和 cold；公开委派 runner 也被实际 crate 消费。

`examples/model_usage_contract.rs` 只调用公开 SDK/HTTP，消费根数字 fixture；实际 crate 消费也调用 UsageOptions 和 Session::usage。最终默认/MCP、examples、源码外消费及共同脚本结果见 [development](development.md)。测试是受控本地验证，不等于真实 provider/IAM/远端 MCP 或断电实验；target 由根共同验收结束后清理，不动 Cargo.lock 和全局依赖缓存。
