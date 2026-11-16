# SDK 修复后追审（2026-10-30）

追审时确认 **2 项 P1 缺口**，均有可复现时序；审查阶段没有修改生产实现。

- 上一轮143项共同验收和原生通过记录保留，它们没有覆盖下面两种组合。
- 后续修复单独记录于下节。

审查对象是两项10月30日修复后的未提交工作区。

- 来源摘要见 [review-manifest.json](review-manifest.json)，实际输出见 [observed-results.json](observed-results.json)。
- Atlas已有索引与当前源码行号不一致，因此定位以当前文件和公开SDK复现为准，没有重建全仓索引。

## 修复进度

两项P1均已修复并完成三语言验收：[恢复身份修复](../../../openspec/changes/archive/2026-10-30-bind-recovery-snapshot-identity/proposal.md)、[参数持久化修复](../../../openspec/changes/archive/2026-10-30-persist-tool-arguments-once/proposal.md)。

- F01固定扫描到的原对象身份，授权与任务收尾不持全局结构门。
- F02以原请求保存唯一toolCalls/arguments，call沿原responseRef/provider ID配对，parsed参数保留独立快照。
- 没有提高Journal或默认wire上限。

验收计数：

- 最终TypeScript **387/387**及类型检查、Python **487/487**、Rust默认/MCP全量与examples/fmt通过。
- 实际npm tarball、sdist→wheel默认/MCP及crate默认/MCP源码外消费通过。
- 16组共 **152** 项共同对照一致，其中[工具参数对照](../../../scripts/check-tool-arguments-contract.py)新增9项，包含48KB输入、200/490/520KB参数、转义、多调用、冷读、原始参数空白与冻结payload、工具回执后SIGKILL恢复。
- 4个分发产物中的105个源码文件逐字节匹配当前源码，版本及11项共同schema保持0.1.0。

回归入口：

- 同ID重建的正常门闩回归分别见[TS](../../../typescript/test/session-management.test.ts)、[Python](../../../python/tests/test_session_metadata_delete.py)、[Rust](../../../rust/tests/recovery_snapshot_consumer.rs)。
- 大解析参数、parse一次、分片读取、prepared写失败、超maxArtifactBytes和已保存tool result后批次未提交的恢复分别见[TS](../../../typescript/test/tool-facts-end.test.ts)、[Python](../../../python/tests/test_tool_arguments_storage.py)、[Rust](../../../rust/tests/tool_argument_storage.rs)。
- Rust也覆盖缺失原响应引用拒绝、prepared不可改写和真实Journal冷重放；正文四个故障探针在最终TS dist上复验通过。
- 以下保留追审时的原始观察，原manifest、输出和反例脚本不重写。

### 对验收描述的补充核对

在随后全面文档核对时确认：Python已有F01实现，但当时测试文件没有完整A/B授权门闩、同ID重建、新对象close、旧recover放行的专用断言。

- 现补入`test_recover_snapshot_does_not_resume_same_id_replacement_after_close`，先核对新对象close后没有execute授权重入、旧recover不改新Journal/调用数，再显式resume完成。
- 临时使用旧ID-only算法的负控被新断言拒绝，Python全量488项通过。
- Rust也补齐初审R03/R04/R05直接反例及R06双身份断言，默认/MCP全量通过。
- 当前8项状态与本轮78项共同复验见[矩阵顶部](../../implementation-matrix.md)，不把旧回归描述当作当时已有这些断言的证明。

## F01 · P1：旧 recover 会恢复同 ID 的新对象

[TypeScript recover](../../../typescript/src/core.ts:315) 和 [Python recover](../../../python/src/solaris_agent/core.py:393) 先枚举ID，随后逐个按ID加载并resume。它们没有固定扫描时的对象身份。

- A的恢复等待授权时，B可以被删除并以相同ID重建。
- 轮到B时，load返回的是新对象，旧recover因此跨过新对象后来的close，再次派发其输入。

纯公开API时序：

1. 创建A/B，ID排序保证A在前。让recover停在A的execute授权回调。
2. 删除旧B，同ID创建新B，给新B接纳输入，等待第一次模型请求开始。
3. `Session.close()`新B，保留未结束检查点；宿主没有为新B发起新的resume。
4. 放行A。旧recover继续按ID查到新B，并恢复它。

- TypeScript和Python均观察到模型调用从1变成2，新B输入完成。TypeScript的新Journal从2099 bytes增加到3315 bytes。
- 这个问题没有绕过新对象的当前execute授权，也不会复活已取消终态；缺陷是旧恢复操作越过了对象代次和新close边界。

Rust的 [recover](../../../rust/src/core.rs:1112) 在释放storage gate之前保存`Arc<Stored>`快照，后续resume对原对象检查deleted，未按旧ID绑定新对象。同一受控时序的结果见观察文件。上一轮Python的删除竞争回归只覆盖删除后跳过目录，没有覆盖删除、同ID重建、接纳新工作、close这一组合。

- 复现：[TypeScript](recover-recreate.mjs)、[Python](recover_recreate.py)、[Rust对照](recover-recreate-rust/src/main.rs)。
- 修复方向是让恢复扫描保留可核对的原对象身份，借助既有生命周期边界复核；仅在load之后检查新对象的deleted标志不能识别这个替换。

## F02 · P1：工具参数仍重复持久化，合法响应会超Journal批次上限

正文codec只移除了text/blocks。

- 工具响应中的arguments仍同时存在于assistant.toolCalls和ToolCall.rawArguments，且与conversation状态合批：[TypeScript](../../../typescript/src/core.ts:1591)、[Python](../../../python/src/solaris_agent/core.py:2445)、[Rust](../../../rust/src/core.rs:8004)。
- TypeScript的 [codec](../../../typescript/src/response-codec.ts:53) 只去content/blocks，没有消除这两份参数。

输入固定为48,000字节的`q`，工具参数为`{"blob":"x…"}`。

- TS使用默认Chat Completions协议和真实本机HTTP/SSE，490,000字节参数对应wire **490,268 bytes**，低于512KiB上限；输入也低于64KiB限制，工具schema没有maxLength。
- 模型响应已持久保存，随后创建工具批次失败，工具没有执行。

| 参数长度 | TypeScript | Python | Rust |
|---|---|---|---|
| 200,000 bytes | completed；模型2次、工具1次 | completed；模型2次、工具1次 | completed；模型2次、工具1次 |
| 490,000 bytes | failed/record-too-large；模型1次、工具0次 | completed；模型2次、工具1次 | failed/record-too-large；模型1次、工具0次 |
| 520,000 bytes | 未另测 | failed/record-too-large；模型1次、工具0次 | 未另测 |

- Python/Rust用受控Protocol返回同类事件，只有TS使用真实HTTP/SSE。
- Python在490,000时成功并不表示完整修复：它在520,000时同样失败，只是内部记录表示使临界点不同。
- 三语言没有共同的工具参数拒绝规则，当前差异由内部JSON重复和合批体积决定。

- 复现：[TypeScript](tool-arguments.mjs)、[Python](tool_arguments.py)、[Rust](tool-arguments-rust/src/main.rs)。
- 修复应覆盖工具调用参数的唯一事实及其历史/执行引用，并保留工具配对和原请求身份；不能只外置text/blocks，也不能靠提高Journal上限解决。

## 正文失败与恢复的已验证边界

新增 [body-faults.mjs](body-faults.mjs) 复制当前TS dist到临时目录，仅在复制品插入IO门闩和部分写故障，使用300,008字节正文。它不改源码或原dist，四个场景均满足预期：

| 时序 | 观察 |
|---|---|
| body已写，result行只写19字节 | 孤立body未采用；冷恢复截尾后重新采样未提交结果，模型共2次，输出来自第二次 |
| result已提交，final行只写19字节 | 冷恢复采用原结果，模型仍1次，最终completed |
| body写IO等待中取消 | 取消先持久化；迟到body未发布成功，冷恢复仍cancelled，模型1次 |
| body写IO等待中close | close等待IO结束；没有已提交result，显式冷recover重新采样后完成，模型共2次 |

另执行TS真实artifact目录写失败及完整result写入后丢回执恢复回归，共 **2项**，Python生命周期/IO定向回归 **18项**，Rust正文错误、已保存generation/summary结果、大正文冷读和删除恢复回归 **5项**。

- 正文写失败均沿storage-failed非重试路径处理；事实读取在授权等待后删除旧对象的定向回归通过。
- 日志见 [Python](python-selected-checks.log) 和 [Rust](rust-selected-checks.log)。

这不等于所有故障时序都已动态穷尽：

- Rust未对body写入errno与cancel/close同一微时序做强制注入。
- Python使用了既有Journal/IO及正文错误回归，没有复制TS四个部分写组合。
- 没有新增真实provider/IAM、远端业务MCP或主机断电验证。
- Rust consumer是源码目录外path dependency测试，不是本轮分发包消费验收；临时编译target在结束后清理。

## 运行入口

在仓库根目录使用已经构建的TS dist：

```sh
node docs/reviews/sdk-repair-followup/tool-arguments.mjs 200000
node docs/reviews/sdk-repair-followup/tool-arguments.mjs 490000
node docs/reviews/sdk-repair-followup/recover-recreate.mjs
node docs/reviews/sdk-repair-followup/body-faults.mjs
PYTHONPATH=python/src python/.venv/bin/python docs/reviews/sdk-repair-followup/tool_arguments.py
PYTHONPATH=python/src python/.venv/bin/python docs/reviews/sdk-repair-followup/recover_recreate.py
```

Rust两个consumer各自保留锁文件。使用专用临时target，完成后清理：

```sh
CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/tmp/solaris-repair-audit-target cargo run --locked --manifest-path docs/reviews/sdk-repair-followup/tool-arguments-rust/Cargo.toml -- 490000
CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/tmp/solaris-repair-audit-target cargo run --locked --manifest-path docs/reviews/sdk-repair-followup/recover-recreate-rust/Cargo.toml
CARGO_TARGET_DIR=/tmp/solaris-repair-audit-target cargo clean --manifest-path docs/reviews/sdk-repair-followup/recover-recreate-rust/Cargo.toml
```

原反例脚本保留为审查证据，输出随当前实现变化；正常期望行为断言与共同对照入口见上面的修复记录，不把打印成功等同于SDK正常回归通过。
