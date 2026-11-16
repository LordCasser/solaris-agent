# SDK 更新补充对抗审查

当前R01–R06及后续F01–F02均已修复；逐项实现和直接测试入口见[矩阵顶部](../../implementation-matrix.md)。追审两项也已有[修复与复核记录](../sdk-repair-followup/README.md)。以下保留初审及第一轮验收的当时观察，不作为当前未解决清单。

初审对象为九项SDK更新后、当时尚未提交的工作区。确认 **6 项缺陷：3 项 P1、3 项 P2**，均有可运行复现。

- 初始审查没有修改生产实现；以下保留当时的反例与观察。
- 修复进度另列，历史验收记录仍只证明其当时覆盖的场景。

- 源码快照见 [review-manifest.json](review-manifest.json)。
- Atlas 的已有索引行号与当前文件不一致，本审查以实际源码、公开 SDK 调用及执行结果为准，没有重建全仓索引。
- 复现使用临时数据目录和受控 provider，不读取真实凭据。
- Rust 使用源码目录外的 public API consumer、path dependency 指向当前源码；它不是新一轮分发包验收。

## 修复进度（2026-10-30）

[repair-sdk-read-lifecycle](../../../openspec/changes/archive/2026-10-30-repair-sdk-read-lifecycle/proposal.md) 已完成 R01、R03、R04、R05、R06 的三语言修复与验收。

- TypeScript 375 项、Python 476 项、Rust 默认/MCP 全量及三语言实际分发消费通过；62 项共同对照通过。
- 正常回归已覆盖 child 自身 turn、事实真实身份、空页/inline/artifact、授权等待期间删除并重建、恢复跳过被删对象及二次冷恢复。

R05 的策略已经明确：

- 完全拒绝基础 session read 时，先拒绝再定位 requestRef。
- 基础 read 获准后，具体请求继续检查原模型/来源授权，403/503 与未知 ref 的404保留。
- 基础元数据权限不等于材料正文读取权，不通过聚合无关历史来隐藏这个边界。

R02 的 [deduplicate-model-response-storage](../../../openspec/changes/archive/2026-10-30-deduplicate-model-response-storage/proposal.md) 也已完成三语言验收归档。

- canonical blocks复用现有artifact；Journal编码消去响应、历史和终态中的重复正文，冷重放先还原再验证，内存及公开DTO保持完整。
- TypeScript同时处理loop前缀和旧turn快照，Rust处理timeline/safe-point固定形状的嵌套副本。
- 正文文件写失败在Journal可用且无优先停止时保存不可重试的storage-failed attempt及失败终态，不重采样；文件丢失、摘要不符、引用与内联正文冲突均按损坏拒绝。

最终原生回归：

- TypeScript **380/380**、Python **480/480**、Rust默认 **217**／MCP **222**，类型/示例/格式检查及实际tarball、sdist→wheel默认/MCP、crate默认/MCP源码外消费通过。
- 根 **143** 项共同对照全部通过（原136项加大正文7项），包括真实本机SSE的300KB、500KB、转义与reasoning、冷读、冻结历史及下一轮payload。
- Journal的1MiB单批上限和原输出限制未提高或降低。
- 四个分发归档的105个运行时/类型源码文件与最终源码一致，版本仍为0.1.0；Rust target已清理6.8GiB。

正常回归入口见 [TypeScript事实](../../../typescript/test/tool-facts-end.test.ts)、[正文与冷读](../../../typescript/test/interactive.test.ts)、[Python请求读取](../../../python/tests/test_read_snapshot.py)、[正文存储](../../../python/tests/test_response_storage.py)、[Rust恢复/删除](../../../rust/tests/session_metadata_deletion.rs)、[正文与失败](../../../rust/tests/runtime.rs)和[三语言大正文对照](../../../scripts/check-large-response-contract.py)。

- 源码快照、观察结果与原复现脚本保留为修复前证据；脚本打印的是当前运行时结果，不替代正常测试断言。
- 本轮再次按当前代码复核，补齐Python F01门闩与Rust R03/R04/R05直接读取及R06身份断言；此前关于“正常回归覆盖”的表述不充分，补测记录见[矩阵](../../implementation-matrix.md)。
- 这项更正不改写下面的初审反例或原manifest。

## R01 · P1：Rust 删除与恢复并发后留下持续的启动故障

[recover](../../../rust/src/core.rs:1109) 先取得 ID 列表，再释放 storage gate，随后逐个 load/resume。若 B 在快照后删除，load 会得到没有 init 的空 Journal；[resume](../../../rust/src/core.rs:2804) 先 repair_tail，重建 B 的目录和零字节 main.jsonl，随后在 [init.unwrap](../../../rust/src/core.rs:2832) panic。

确定性时序：创建 A、B 后关闭；新 server 的 recover 在 A 的 execute 授权门闩暂停；删除 B；放行 A。

- 首次 recover panic，B 的 Journal 被重建且长度为 0。
- 关闭服务、再创建 server，第二次 cold recover 同样 panic。因此这不是单次调用失败，受影响数据卷的后续恢复也会失败。

- 证据：[consumer 源码](recover-delete/src/main.rs)、[观察结果](recover-delete/observed-result.json)。
- 修复应使恢复仅处理仍存在且具备初始化的对象，并在加载/恢复与删除之间重新核对对象生命周期；缺失或已移除对象不能进入修尾建文件路径。只移除 unwrap 不能解决空目录被重新创建的问题。

## R02 · P1：合法大正文通过协议检查，却在 interactive 最终提交失败

- TypeScript 默认 Chat Completions 协议接收 **300,158 bytes** 的真实本机 SSE，正文为 **300,000 bytes**，一次模型请求已成功且 response() 可读取完整正文。但最终 input 为 `failed/record-too-large`。
- 同一配置下 200,000 bytes 正文完成成功。
- Python 的公开 Protocol fixture 同样复现 300,000 bytes 正文失败；Rust 有同类静态路径，本轮未实跑其容量反例。

[TypeScript 完成提交](../../../typescript/src/core.ts:1572) 在一个批次中保存 turn.terminal.text、assistant.content、assistant.blocks 中的 text、input.terminal.output，约四份相同正文；[Journal](../../../typescript/src/journal.ts:217) 单批限制为 1 MiB。Python 的对应完成路径在 [core.py](../../../python/src/solaris_agent/core.py:2342)。

- 300 KB 正文既低于 512 KiB wire 限制，也低于 core 的 1 MiB 正文与 reasoning 限制，重复存储却使合法输出无法完成。
- 证据：[真实 HTTP/SSE 复现](large-response.mjs)、[Python 复现](large_response.py)。
- 应拆分为持久表示修复：复用原响应事实，消除最终状态中的重复正文，或在接纳前给出与可提交表示一致的明确限制；共同 [session-service 合同](../../../openspec/specs/session-service/spec.md:70) 已明确不得以提高单批上限替代消除重复。

## R03 · P1：TypeScript interactive 子 conversation 工具事实接口不可用

child 正常完成并执行 query/end 两次工具调用后，公开 `toolFacts({requestId,conversationId:childId})` 仍返回 `investigation-forbidden/403`。`readToolValue` 共用同一 scope 入口，也被阻断。

[factScope](../../../typescript/src/core.ts:1750) 先以 ownerSubmissionId 找到 child，随后 [1755 行](../../../typescript/src/core.ts:1755) 又统一要求 interactive conversation.turn.id 等于父 input.turnId。子 conversation 使用自己的 turnId，这个条件必然失败。

- 应区分主 conversation 的 input turn 与 child 自身 turn，并保留原输入/归属范围约束。
- 证据：[公开 SDK 复现](child-tool-facts.mjs)。此前只验证 interactive 主 conversation 的事实读取，未覆盖正常完成 child 的公开读取路径；共同 [工具事实合同](../../../openspec/specs/tool-conversations/spec.md:214) 已开放 requestId/conversationId scope。

## R04 · P2：删除完成后，TypeScript/Python 的旧句柄仍可读取工具证据

成功 delete 后，旧 Session 的 view/submit 已失效，但 `toolFacts/tool_facts` 和 `readToolValue/read_tool_value` 仍返回保存在内存中的参数与 inline evidence。

- TypeScript 的 [factScope](../../../typescript/src/core.ts:1743) 和 [factReadAllowed](../../../typescript/src/core.ts:1764) 只检查 server.closed/journal.faulted，没有检查 deleted/journal.isClosed。
- Python 的 [facts._authorize](../../../python/src/solaris_agent/facts.py:75) 也绕开了 stored._require 的 deleted/deleting 校验。

- 证据：[TypeScript](deleted-tool-facts.mjs)、[Python](deleted_tool_facts.py)。
- 这不是对任意其他主体权限的直接绕过：原 read 授权仍执行；缺陷是已经接受删除的旧对象继续提供查询，违反永久失效语义。
- 生命周期检查须覆盖授权等待前后，不能只补最外层入口一次检查。

## R05 · P2：response 查询在完全撤销 read 后仍暴露 requestRef 是否存在

TypeScript/Python 的旧 Session 在所有 read 均被拒绝时，对已完成且存在的 ref 返回 forbidden/403，对随机不存在的 UUID 返回 response-not-found/404。查询方可以据此探测受限请求的存在/完成事实。

- TypeScript 的 [response](../../../typescript/src/core.ts:1903) 在授权前 locateRequest；Python 的 [response](../../../python/src/solaris_agent/core.py:3371) 同样先定位并判断完整结果，之后才检查 read。
- 另外，在允许基础空 sources read、拒绝私有材料 read 时，context 的已知 ref 为 403、未知 ref 为 404；基础 read 检查没有覆盖请求级存在性策略。

- 证据：[TypeScript](request-ref-oracle.mjs)、[Python](request_ref_oracle.py)。未观察到正文泄露。
- 应统一请求读取的授权与存在性响应顺序；细粒度来源拒绝时如何遮蔽存在性也应明确，不能简单对所有旧历史聚合授权而误拒原本允许读取的请求。

## R06 · P2：TypeScript workflow 工具事实缺少共同合同要求的 conversationId

正常 workflow 调查执行 query/end 并成功完成后，`toolFacts({requestId,investigationRef})` 的每项仅有 investigationRef，没有 conversationId。Python/Rust 的对应构造都携带该字段。

- [TypeScript fact 构造](../../../typescript/src/core.ts:1797) 只展开 scope；workflow scope 仅包含 investigationRef。
- [ToolFact 类型](../../../typescript/src/types.ts:51) 又将 conversationId 声明为可选，类型检查无法发现遗漏。
- 共同 [工具事实合同](../../../openspec/specs/tool-conversations/spec.md:214) 要求所有事实携带真实 conversationId，workflow 另外保留 investigationRef；调用方按真实 conversationId 关联 activity/tool SSE 时会得到 undefined。

- 证据：[完整公开 workflow 复现](workflow-fact-identity.mjs)。
- 应在响应构造与公共类型中明确必需的真实身份，保留 query scope 的互斥语义，并对三语言响应字段做对照；查询参数互斥不意味着结果身份也互斥。

## 未计入确认缺陷

- **事实 value 可修改持久状态：未复现。** TypeScript 的返回值引用了记录，但 Journal 对嵌套值做深冻结。修改嵌套数组失败，热读和冷重开均保持原值。证据：[frozen-fact-values.mjs](frozen-fact-values.mjs)。
- **混合阻塞 batch：条件性设计盲区。** 三语言按顺序 await 同一工具 batch；若 observe(wait=true) 排在其目标继续执行所需的 send 之前，后者无法先执行。已有反例依赖自定义 Protocol 的外部消息依赖，尚不足以认定为原生等待图漏掉的 runtime 环。当前串行批次的约束与先完成消息/动作再等待的指引，已在[执行边界](../../design/runtime/05-conversations.md#54-并发与额度)和[同树等待](../../design/runtime/12-agent-communication.md#125-调度场景与观察)写明；运行时不推断外部业务依赖，本条保留为模型编排边界，不列为已确认的等待图环缺陷。

## 复现入口

以下为初审使用的入口，在仓库根目录执行。

- 脚本输出随当前实现变化，退出成功不代表SDK通过回归。
- 正常修复断言已加入原生与共同测试，见上面的修复进度。

```sh
cd typescript && npm run build
```

回到仓库根目录后：

```sh
node docs/reviews/sdk-updates/child-tool-facts.mjs
node docs/reviews/sdk-updates/workflow-fact-identity.mjs
node docs/reviews/sdk-updates/deleted-tool-facts.mjs
node docs/reviews/sdk-updates/request-ref-oracle.mjs
node docs/reviews/sdk-updates/large-response.mjs 200000
node docs/reviews/sdk-updates/large-response.mjs 300000
node docs/reviews/sdk-updates/frozen-fact-values.mjs
PYTHONPATH=python/src python/.venv/bin/python docs/reviews/sdk-updates/deleted_tool_facts.py
PYTHONPATH=python/src python/.venv/bin/python docs/reviews/sdk-updates/request_ref_oracle.py
PYTHONPATH=python/src python/.venv/bin/python docs/reviews/sdk-updates/large_response.py
```

Rust consumer 可使用临时编译目录，验证后清理该目录：

```sh
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_TARGET_DIR=/tmp/solaris-audit-recover-target cargo run --manifest-path docs/reviews/sdk-updates/recover-delete/Cargo.toml
CARGO_TARGET_DIR=/tmp/solaris-audit-recover-target cargo clean --manifest-path docs/reviews/sdk-updates/recover-delete/Cargo.toml
```

- 初审的Rust专用target已清理，保留复现源码；初审未跑完整回归或生产provider/IAM联调。
- 后续修复已转换为正常失败/恢复回归，完整原生、共同对照与分发消费证据见修复进度和两份OpenSpec归档。
- 本次受控验证没有扩大到真实provider/IAM、远端业务MCP或主机断电。
