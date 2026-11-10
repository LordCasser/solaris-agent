# Rust 开发与验证

从 [Rust 原生规范](../openspec/specs/native-runtime/spec.md)和[架构](architecture.md)确认涉及的模块，再读对应[根共享 spec](../../openspec/specs/)。共享功能变化先在根 change 中定义，tasks 分别列出三种语言的实现和失败/恢复验证；纯 Rust 内部结构调整留在本地。设计中的未来能力不自动进入当前范围。

## 当前 SDK 边界与事实读取回归（2026-10-30）

当前配置语义见 [README](../README.md) 和 [架构说明](architecture.md)：`channel.tools` 是用户工具上限，interactive `conversation.tools` 省略时继承、显式空数组关闭、显式列表与上限求交；workflow/loop 的具名 `configurations` 遵循同样规则。技能由 `knowledge.directory` 声明，通过 `Session::configure` 的 `values.knowledge` 选择，并在新 session 创建时冻结；没有 `roles`、`modelTools`、`load_skill`、`preloadSkills` 或通用 hooks API。reasoning block 只保留 `type`/`text`。workflow/loop 进度可由 `find_input(request_id).progress` 读取。

2026-10-30 定点回归补齐初审/追审记录中的 Rust 事实读取边界：`interactive_child_tool_facts_and_values_are_readable` 验证 child 自身 turn 的 facts 和参数读取；`deleted_handle_cannot_read_tool_facts_or_values_after_read_authorization_wait` 在 read 授权等待期间删除并同 ID 重建，旧 facts/value 句柄均拒绝；`request_reads_hide_known_and_unknown_refs_when_basic_read_is_denied` 验证 response/context 对已知和未知 ref 均先返回 403；`workflow_runs_investigation_tools_then_a_separate_report_request` 明确断言真实 `conversationId` 与 `investigationRef`。恢复空 Journal/删除和恢复同 ID 身份分别见 `recovery_snapshot_skips_deleted_session_without_recreating_its_journal` 与 `old_recover_skips_same_id_recreated_after_its_snapshot`。上述是 Rust 原生回归，不替代根任务的共同 HTTP 对照。

这些当前回归与下面按日期保留的历史验收记录用途不同；旧记录只陈述当时执行过的范围和结果，不作为当前完整测试数量或新边界已覆盖的证据。默认及 `mcp` 全套仍以 `cargo test --locked` 与 `cargo test --locked --features mcp` 为准。

## 构建与装配

以下命令均在 `rust/` 执行，需要支持 edition 2024 的 Rust 工具链。`Cargo.lock` 固定解析结果，使用 `--locked` 防止验证顺带改变依赖。

```sh
cargo check --locked
cargo test --locked
cargo test --locked --features mcp
cargo check --locked --examples
python3 scripts/check-package.py
```

`scripts/check-package.py` 打包当前 crate、解到临时目录，再让独立 consumer 分别通过默认配置和 `mcp` feature 编译并执行 crate root API 测试。测试装配 generation 与 workflow/native tool，确认实际工具结果、关闭重开后读取原结果和同 ID 去重；另以消费示例子进程持有真实 OS 文件锁，核对第二个独立 consumer 得到 `volume-already-open` 和无路径 details。脚本复用本项目 `target/` 作为 `CARGO_TARGET_DIR`，退出时清理 consumer 临时目录。

默认 feature 为空；只需 MCP 时添加 `features = ["mcp"]`。`--all-features` 当前等同于启用这一可选能力，但具体改动优先选择对应入口，不重复全量运行已经通过且没有新疑点的测试。

可直接从 [`examples/generation.rs`](../examples/generation.rs) 看完整 crate 装配：普通 handler、授权和凭据 trait，替换受控 `Protocol`，创建 session、提交并等待结果，显式关闭。该示例不连接外部模型：

```sh
cargo run --locked --example generation
```

HTTP/BYOK 的 [`examples/http_server/`](../examples/http_server/) 由两份文件组成：`router.rs` 是参考交付层（`Authenticator` 与 `create_http_router`，非 SDK 合同，使用方可复制修改），`main.rs` 使用默认 `ChatCompletions`、Axum、演示认证与环境凭据装配入口，启动时由宿主显式 `recover`，退出时 await core 关闭。环境变量和 Docker build context 见 [Rust README](../README.md)。演示主体不是生产 IAM 实现；真实联调记录应写明 endpoint、模型、授权方式和覆盖路径，不把示例构建通过当作联调成功。

引用 HTTP 交付层的测试文件（`http.rs`、`audit_http.rs`、`http_sessions.rs`、`public_api.rs`、`model_identity.rs`、`timeline.rs`）经文件顶部 `include!("../examples/http_server/router.rs")` 共享参考实现源码，同 crate 编译并只依赖 crate root 公开导出；`model_usage_contract.rs` 与 `timeline_contract_server.rs` 两个示例以 `#[path]` 模块共享同一文件。原 `adapters/http.rs` 的错误响应单元测试已迁至 `tests/http.rs`。

## 按失败路径选测试

| 改动边界 | 受控验证入口 | 需要主动验证的条件 |
|---|---|---|
| 接纳、授权、额度与停止 | [`runtime.rs`](../tests/runtime.rs)、[`audit_runtime.rs`](../tests/audit_runtime.rs)、[`audit_workflow.rs`](../tests/audit_workflow.rs) | 原 ID 重试、当前 model 授权、取消旧 turn 不停止新 worker、并发 workflow 只创建一个 active 调用、finish 后 context 失效、原预算与期限不重置 |
| 关闭、timer 与恢复资格 | [`audit_lifecycle.rs`](../tests/audit_lifecycle.rs)、[`recovery.rs`](../tests/recovery.rs) | 授权等待后 close/cancel、loop timer 迟到、队列已取消后的恢复、冻结 request 重发、已保存结果不重新采样、未知外部结果不重放 |
| 日志及冻结历史 | [`journal.rs`](../src/internal_tests/journal.rs)、[`audit_history.rs`](../src/internal_tests/audit_history.rs)、[`recovery.rs`](../tests/recovery.rs) | 完整历史不可改写、仅修复尾片段、批次失败不前进、工具组闭合、摘要只引用选区证据、取消后不采用迟到摘要 |
| 响应正文存储与冷还原 | [`native_codec.rs`](../src/core/storage/native_codec.rs)、[`runtime.rs`](../tests/runtime.rs)、[`tool_facts_end.rs`](../tests/tool_facts_end.rs) | 500KB含JSON控制字符的输出、message/terminal/timeline snapshot引用、冷读与下一轮上下文、artifact失败不成功/不重采样、非法ref与引用/正文冲突 |
| 不可变共享快照 | [`record_snapshots.rs`](../src/internal_tests/record_snapshots.rs)、[`journal` 单元测试](../src/core/storage/journal.rs)、[`read_snapshot.rs`](../tests/read_snapshot.rs) | 长历史记录引用共享、提交后旧版本和冻结 payload 不变、校验/写入失败不发布、授权等待期间失权拒绝交付、取消后不采用新结果 |
| conversation 委派 | [`delegation.rs`](../tests/delegation.rs)、[`delegation_contract.rs`](../examples/delegation_contract.rs) | 并行/单许可 idle、创建幂等/限深/容量、单向工具上限与嵌套 ask 来源、局部停止、send 与 end 竞争、原创建/观察/消息/冻结 ask 恢复、主历史隔离 |
| 读取、消息和 SSE | [`read_snapshot.rs`](../tests/read_snapshot.rs)、[`audit_events.rs`](../tests/audit_events.rs)、[`http_sessions.rs`](../tests/http_sessions.rs) | 授权等待期间返回捕获快照、已提交消息不丢失、断连不取消业务、身份/材料失权关闭观察、首事件前失权仍为 JSON 错误 |
| HTTP 与定义 | [`http.rs`](../tests/http.rs)、[`audit_http.rs`](../tests/audit_http.rs)（经 `include!` 共享 `examples/http_server` 参考实现源码）、[`audit_definition.rs`](../tests/audit_definition.rs) | 路径编码、请求体限制、可信身份字段、generation 拒绝工具配置、错误不泄露 provider 正文或凭据 |
| 数据卷进程所有权 | [`storage_ownership.rs`](../tests/storage_ownership.rs)、[`storage_owner_consumer.rs`](../examples/storage_owner_consumer.rs)、`scripts/check-package.py` | 双进程同卷拒绝及不改业务文件、符号链接别名、独立卷、正常关闭释放、SIGKILL 后接管并显式恢复原工作 |
| 模型 attempt 类型边界 | `attempt`、`core::attempt_record_tests` 和 [`runtime.rs`](../tests/runtime.rs) | 旧 wire fixture 重放、缺/坏必需字段、非法终态与错误字段组合、key 一致性、未知扩展保留、usage 累计覆盖且缺失保持未知 |
| Chat Completions | [`protocol.rs`](../tests/protocol.rs)、[`audit_definition.rs`](../tests/audit_definition.rs) | 分块 UTF-8/CRLF、结束标识不完整、重复 finish/tool ID、usage 未知、provider 错误分类、wire 字段与估值一致 |
| MCP feature | [`mcp.rs`](../tests/mcp.rs) 与启用 feature 的完整回归 | 参数 schema、RMCP fixture、绑定连接和显式关闭；连接变化、停止与未知结果还要结合共享工具合同审查 |

例如只验证生命周期竞争可执行：

```sh
cargo test --locked --test audit_lifecycle
```

测试文件是代码证据，不表示表中每条合同都已有穷尽测试。尤其自定义 handler 的阻塞行为、真实远端取消和磁盘延迟不能由受控 fixture 自动推导；新增相关实现时须补对应失败验证。

## 文档与 OpenSpec

仅修改文档和链接时，不要求触发 Cargo 编译。两层规格分别验证：

```sh
# 在 rust/ 验证原生实现约束
openspec validate --all --strict --no-interactive

# 回仓库根验证共同合同
cd ..
openspec validate --all --strict --no-interactive
```

同时检查 Markdown 相对文件链接，确认根 spec 的功能仍只有一份、本地文档准确区分已完成的 attempt 闭环和其余动态记录。历史验收数量和真实联调范围统一引用[实施矩阵](../../docs/implementation-matrix.md)及[原生审查](../../docs/native-sdk-audit.md)，本地不再维护另一份完成清单。

## 共享快照验证记录（2026-10-26）

[share-record-snapshots](../openspec/changes/archive/2026-10-26-share-record-snapshots/tasks.md) 已审查并归档，记录表改为标准库 Arc 共享快照。`CARGO_BUILD_JOBS=2 cargo test --locked --all-features` 通过 68 项；`CARGO_BUILD_JOBS=2 cargo check --locked --examples` 与默认 `cargo build --locked --example server` 均通过。另通过 `cargo fmt --check`、Rust 范围 `git diff --check`、归档前本地 OpenSpec strict（4/4）和 18 个 Markdown 文件的相对文件链接检查。

新增证据包括 128 条长历史的引用共享、旧快照及冻结 payload 隔离、validator 借用未变正文、确定性文件写入失败不发布、授权等待期间失权拒绝交付与取消后旧视图不采用结果；既有工具未配对测试还验证损坏候选不污染旧快照。没有改写上一轮 64 项回归的历史记录，亦未新增真实 provider、IAM、Docker 或容量验收。当时阻塞 I/O 隔离和核心记录类型化仍为未完成提案；后续存储隔离实施记录见下。

归档后本地 OpenSpec strict 通过 3 项（current spec 与两项未完成 change）；归档记录和入口的相对文件链接检查通过。

## 阻塞存储验证记录（2026-10-26）

[isolate-blocking-storage](../openspec/changes/archive/2026-10-26-isolate-blocking-storage/tasks.md) 已完成实现、审查并归档。`core::storage_tests` 的单线程 Tokio fixture 覆盖取消 await 后事务完成一次、同 session 次序、关闭等待在途提交及关闭先行后的旧提交拒绝；Unix FIFO 对真实 replay 读取施加等待，同步基线约 105ms，隔离后仍挂起时其他 session 公开 open、10ms timer 和并发同 key load 约 12ms 完成。`journal::partial_write_tests` 验证实际 write_all 部分写入失败、fault 不发布、修尾后续写。workflow 工具回归增加真实大附件写入、读取、hash 和 journal receipt 配对。

这是受控调度与恢复证据，不是生产磁盘性能、掉电或远端动作取消承诺。最终构建命令和测试计数在本 change tasks 记录，历史 68 项共享快照验收不改写。

## 模型 attempt 类型验证记录（2026-10-26）

[type-core-records](../openspec/changes/archive/2026-10-26-type-core-records/tasks.md) 已完成模型 attempt 闭环、审查并归档。新增 4 项单元测试和 1 项生产集成测试：旧 wire 形状三批 JSONL 重放、serde 未知字段/usage 往返、必需字段及终态/错误组合损坏拒绝、提交拒绝不发布、累计计量覆盖及缺失 output 保持未知。optional flattened enum 吞错和错误字段落入扩展后覆盖 typed 状态均有反例覆盖。

这不是全部核心记录类型化，也不新增真实 provider/IAM 证据。最终全 feature 78 项测试、examples 检查与默认 server 构建通过，证据见本 change tasks；历史共享快照及存储隔离验收不改写。

最终三语言 HTTP/SSE/SIGKILL 共同检查通过，13 组稳定可观察结果一致；范围与证据见[根实施矩阵](../../docs/implementation-matrix.md#语言原生架构调整2026-10-26)。两个 change 均使用 `--skip-specs` 归档，已合并的 current spec 不重复应用。

## 构建产物

2026-10-26 初始 `0.1.0` 包边界验收：`cargo test --locked` **80 项**、`cargo test --locked --all-features` **84 项**通过，计数包含私有模块的 3 个编译失败文档测试。默认 examples 检查、格式检查与 diff 检查通过。实际 `.crate` 解包后的独立消费者使用默认配置通过 **2 项**、MCP 配置通过 **3 项**，覆盖公开 trait、generation、workflow/native tool、关闭重开及恢复、原 ID 幂等重试和 MCP 根入口。测试只使用本地 fixture，没有发布到 registry。

Rust 验证结束及时清理本次产生的项目 `target/` 编译残留，保留 `Cargo.lock` 和全局 Cargo 缓存。若 target 在任务开始前已有文件或其他进程正在构建，先确认产物归属，不能删除他人验证结果。只做文档检查时不构建，也不顺手清理既有 target。

## 调查 end 与工具事实验证（2026-10-26）

`tests/tool_facts_end.rs` 验证本机 end 首轮完成、无 schema/纯文本失败、无效参数纠正、混合/多个 end 全部配对且零副作用、loop 继承、大参数/证据分片、固定提交位置和跨 submission 拒绝、读取撤权、终态重开只读。证据保存后阻塞授权的受控竞争覆盖取消与 end 撤权；权限未知覆盖阻塞、原接纳输入与显式恢复。

恢复验证将已关闭 journal 保留到证据、配对、调查终态三个完整提交前缀，再重开并显式恢复，检查候选身份和一次模型调用不变；其中调查终态前缀也覆盖父 handler 尚未保存 finish 的边界。重开时提供不同结束 schema，原候选仍按保存定义读取。这些是提交边界重放测试；实际磁盘失败与不发布内存的验证仍由 journal/storage 单元测试承担，不把截取前缀描述为真实磁盘故障。

启用 MCP 后，同文件通过本地 RMCP HTTP fixture 调用工具，再通过本机 end 完成，验证与本机工具相同的参数、证据和事实。该 fixture 不代表真实业务 MCP 或模型服务联调。`tests/public_api.rs` 在父 handler 中只用 crate root API 读取事实与候选原值，供 `scripts/check-package.py` 从实际 `.crate` 分发产物运行默认/MCP 外部消费验证。

根 `scripts/workflow-contract-cases.json` 的 10 组共同受控响应由 `examples/workflow_contract.rs` 消费：

```sh
cargo build --locked --example workflow_contract
cd ..
python3 scripts/check-workflow-contract.py rust
```

适配器只通过公开 API 取数，比较调用次数、成功候选来源、结构化工具状态、schema/system 义务与关闭重开后的事实。它不读取根 expected 来决定响应，也不把普通文本改装为 end。

本轮最终验证：`cargo test --locked` 95 项、`cargo test --locked --features mcp` 100 项通过（均含 3 项 crate 私有模块 compile-fail doctest）；新调查/事实测试分别为 15/16 项。`cargo build --locked --example server --example workflow_contract`、`cargo fmt --check`、Rust OpenSpec strict（1/1）、更新文档相对链接与 `git diff --check` 通过。共同 workflow fixture 的 10 项 Rust 响应全部匹配。实际 `solaris-agent-0.1.0.crate` 解包后的源码外 consumer 默认 2 项/MCP feature 3 项通过，使用公开事实和值读取入口；本次仍是初始 0.1.0 本地分发验证，没有正式发布或真实 provider 联调。

独立对抗复核另外补充三个定点回归：父期限尚未到达、最后 end 授权跨过子期限时仍按 deadline 取消；格式化完成后的最后配对授权被撤销时，保存明确失败配对且不出现 unclosed-tool-batch；无结果证据时保留 invalid-tool-result/tool-evidence-too-large 的结构化原因及 unknown 结果状态。

end 当前工具授权的 8 个位置均有覆盖：出生检查，以及其后 7 个检查位置的 Denied/Unknown 共 14 组交错；Denied 先配对再失败，Unknown 保持未终态并沿原调用显式恢复，所有恢复仍只采样一次。

## 调查遗漏 end 纠正验证（2026-10-27）

共同 change `correct-missing-workflow-end` 沿原调查循环处理正常无工具文本停止：非空 assistant 正文、固定 system 反馈及消费原 request 位置在同一提交保存；空正文只保存反馈，原 result 不改写。反馈不新增接纳输入或工具回执，原模型、工具和上下文预算继续累计。`stop=stop` 携带工具调用仍按 `invalid-output` 拒绝。

`tests/tool_facts_end.rs` 新增 7 项测试，覆盖 workflow/loop 调查在取证前后纠正、多次和空正文、原工具证据复用、模型与上下文额度耗尽、结果/纠正/下一冻结请求三个提交边界恢复，以及纠正后的真实阻塞压缩路径。授权等待的暂停 fixture 验证取消、关闭、较早子期限、撤权和 Unknown 后显式恢复；子期限跨过异步授权时，sample 读取原结果与纠正前两处均检查 Denied/Unknown 的四种组合，按 deadline 收尾。既有恢复测试增加子调查成功后期限到达、父流程仍采纳原候选；历史 `missing-end-call` 终态重放保持失败，不重新采样。

最终 `cargo test --locked` **102 项**、`cargo test --locked --features mcp` **107 项**通过，均包含 3 项 compile-fail doctest；调查/事实文件分别为 22/23 项。`cargo build --locked --example server --example workflow_contract`、`cargo fmt --check`、Rust OpenSpec strict 与 Rust 范围 diff 检查通过。实际 `.crate` 解到源码目录之外后，公开 API 消费者默认 **2 项**、MCP **3 项**通过，覆盖取证后文本遗漏 end、接收反馈后用原工具结果完成及关闭重开幂等读取。

这些是本地受控协议、权限暂停和完整提交前缀重放验证，没有新增真实模型服务、IAM 或业务 MCP 联调。共同 workflow/HTTP/SIGKILL 同轮结果由根 change 与实施矩阵记录。跨语言验收仍使用本项目 `target/` 的 examples，待根验收结束统一清理，保留锁文件与全局依赖缓存。

## Timeline 分支与历史索引验证（2026-10-27）

本轮承接根 `add-timeline-branch-rewind`，本地实现 change 为 [add-timeline-history-index](../openspec/changes/archive/2026-10-27-add-timeline-history-index/proposal.md)，现已完成共同验收并归档。公开 SDK 接纳/取消签名已改为显式 options；旧调用点和实际 crate consumer 同步迁移。版本仍为 0.1.0，不修改 provider/model 或 usage 的未来设计。

根任务与实际代码证据对应如下，测试是受控验证：

| 根任务 | 验证入口与实际断言 |
|---|---|
| 4.1 | `timeline::tests::balanced_append_shares_body_and_right_path_without_mutating_old_leaf`：4,095→4,096 追加只改变末叶/路径，至少 4,063 项仍由相同 Arc 子树共享；前缀分叉与旧快照保持原值。Journal read-only writer 故障测试同时验证候选消息索引/path 不发布。 |
| 4.2 | `immutable_forks_receipts_fixed_pages_and_restart`：A1/A2/A3/A4→B4、固定旧分页、旧 requestId、CAS、同参原回执及重开；`workflow_checkpoint_continues_without_parse_initial_or_child_reexecution`：父 save 后点、busy、显式新 requestId、parse/initial 各一次、原 child 事实与四次实际受控模型派发。`packaged_timeline_api_forks_and_preserves_old_pages_after_restart` 从公开 crate API 再执行分叉/旧页/重开。 |
| 4.3 | `cancelled_waiter_keeps_commit_ownership_and_close_waits_in_order` 现真实发布 interactive timeline/message index；`cancelled_rewind_publication_invalidates_generation_before_close_obtains_guard` 阻塞 switch publication、丢弃 awaiter、close 等待并验证 records/epoch/observer 同锁发布。`cancellation_authorized_before_switch_cannot_stop_new_branch` 验证旧授权等待取消不停止新输入。`cold_replay_rejects_forged_active_point_and_foreign_point_is_not_found` 与 `cold_replay_rejects_a_receipt_with_missing_operation_parameters` 验证完整损坏行拒绝。 |
| 4.4 | 默认/MCP 全量回归、`cargo build --locked --examples`、actual `.crate` 源码外 consumer 默认及 MCP。consumer 明确执行 interactive rewind、旧分支游标、新后缀与重开，不只编译旧 API。根 HTTP 验收完成前保留 target，最终由根协调清理。 |
| 4.5 | `compaction_projection_keeps_frozen_history_and_source_input` 固定旧请求与同消息 root 不同摘要采用；`compaction_notes_belong_to_original_half_open_range_and_do_not_replay_after_adoption` 使用 m0..m7、notes 1/2/4/8、[1,4) 和 S1→S2，证明右边界不入摘要、内部说明不独立重放、尾部说明各一次。`summary_refs_exclude_same_turn_calls_after_range_end`、`range_rejects_unclosed_and_unpaired_tool_batches` 固定原始调用范围与配对。recovery 的 saved-summary-result/adoption、cancel-before-adoption、frozen-summary-payload 测试保留并通过。 |
| 4.6 / 5.5 | `sparse_aggregates_and_fixed_tail_do_not_expand_control_or_summary_prefix` 使用 16,384 条消息，固定四条尾部和一条稀疏输入读取均少于 40 个索引节点；`empty_branch_depth_and_control_commits_share_the_exact_message_root` 使用 256 层空别名及 4,096 项控制记录，消息 root Arc 与固定尾部访问计数不变。`source_authorization_excludes_sibling_suffix_but_retains_shared_tools` 对实际工具参数撤权，SDK 与真实 Axum/reqwest 的旧 input、messages 固定 head、SSE 均返回 200；旧 requestId 在切换前后使用原 branchId 仍返回 200 且不派发模型；当前受撤权 suffix 输入仍返回 403。兄弟后缀不影响新分支，原分支历史仍拒绝。 |

这些计数仅针对消息索引范围定位和共享，不包含实际正文输出、必须保留输入、具体资源授权、候选 BTreeMap 复制或完整 Journal 校验。冷重建读取完整日志；没有启动快照或第二个索引文件。阻塞 publication 测试复用 rewind 实际使用的提交/发布函数，不伪称主机断电、真实 provider 或远端工具撤销验收。根脚本的三语言真实 HTTP/SSE 与本地假 provider 结果由根共同验收记录负责。

最终代码验证通过：`cargo test --locked` 115 项（含 3 项 doctest），`cargo test --locked --features mcp` 120 项；`cargo build --locked --examples`、`cargo fmt --check`、Rust 范围 `git diff --check` 均通过。本地 OpenSpec strict 为 2/2，7 份新增/相关文档的本地相对链接检查通过。实际 crate 消费命令 `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 python3 rust/scripts/check-package.py` 通过默认 3 项、MCP 4 项，均包含公开 timeline 分叉/固定旧页/重开用例；consumer 在源码目录之外从实际 `.crate` 解包依赖，临时目录由脚本清理。

额外对抗审查确认 rewind 目标即使没有工具来源也需独立 `read` 授权，`rewind_requires_target_read_even_without_tool_dependencies` 验证拒绝后 current 不变。未来性能债务 D-J01 保持独立；没有实测真实 provider/IAM/远端 MCP 或主机断电。旧版本数据卷只离线保留，不用新运行时隐式迁移。

## D-J01 Journal 候选与写集校验（2026-10-27）

本轮原生实现见 [journal-candidate-validation](journal-candidate-validation.md) 与 [本地 change](../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/tasks.md)。只修改 Journal 内部候选与校验；不实施模型身份/usage 的未来设计，不改变版本、公开 API、HTTP 或 JSONL。

最终运行命令与结果（前四项 cwd 为 `rust/`）：

- `cargo test --locked`：122 项通过，35 unit、84 integration、3 doctest。
- `cargo test --locked --features mcp`：127 项通过，35 unit、89 integration、3 doctest。
- `cargo build --locked --examples`、`cargo fmt --check`、`git diff --check -- .` 均通过；包含 `server`、`workflow_contract` 和 `timeline_contract_server`，交由根共同 HTTP 脚本使用。
- `python3 scripts/check-package.py`：实际 `.crate` 打包/验证并在源码目录外解包依赖，默认 consumer 3 项、MCP consumer 4 项通过，包括公开 timeline 分叉、固定旧页和重开。消费者解析到可选 RMCP 3.8.0，SDK 锁文件验证为 3.7.0；本次未修改依赖或 Cargo.lock。
- `cd rust && openspec validate --all --strict`：2/2，通过 native-runtime 与本地 change。

`cargo test --lib journal_candidate_costs -- --nocapture` 的实际计数：256/2048 消息、16 个冻结请求，full 候选分别访问 275/2067 条记录并克隆 4352/34816 个历史消息 Value；仅 state 的热写集均为 1/0。两批 cold 仍分别访问 824/6200 条记录并克隆 13056/104448 条消息，每批 full 加最终 full。计数器仅在 cfg(test) 存在，不是全局 malloc/堆字节测量。墙钟与 IO 单列，具体样本见原生设计。

七项新增测试覆盖独立 optimized/full Journal 逐批合法/损坏对照、各自文件冷重建、旧 Arc 快照、旧压缩请求的 input/turn 来源覆盖、current/branch/safe-point/history-base、坏中间行后伪修复、无关 timeline 索引共享，以及真实 optimized commit 在 owned guard 持有期间丢弃调用 future、完整行丢回执及 close 等待。既有实际半行写入、read-only writer、失败不发布、rewind 迟到提交/资格与授权竞争、冻结请求和工具配对测试同批通过。

只读 TypeScript peer 审查核对 `journal.ts`、`record-tree.ts`、`record-validation.ts`、`session-records.ts`、`history.ts`、`compaction.ts` 的候选发布、依赖失效与完整 oracle；未发现可复现的新增问题。根共同 HTTP/workflow/timeline 结果由根任务记账，本地不重复执行或自行归档。`rust/target` 保留至共同联测完成，随后由根协调清理；保留 Cargo.lock，不动全局缓存。没有真实 provider/IAM/远端 MCP 或断电验收。

## D-J02：旧节点派生身份冻结（2026-10-27）

实现与边界见 [journal-candidate-validation](journal-candidate-validation.md#d-j02重复旧-node-保留原资源与路径) 与 [本地 change](../openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/tasks.md)。`timeline::Indexes::insert` 只为新 node 创建 path/resources；旧 node 保留原资源授权参数和路径。公开 API、HTTP、JSONL、schema、依赖和初始 0.1.0 均不变。

`cargo test --locked` **124 项**通过（37 unit、84 integration、3 compile-fail doctest）；`cargo test --locked --features mcp` **129 项**通过（37 unit、89 integration、3 doctest）。两个新增实际 Journal 测试比较 full/hot、各自独立 cold、旧 payload/Arc 快照、安全点、rewind、新后缀与后继资源；真实 read-only append 故障用例扩展到同值旧 node 和候选 call，原资源不发布。`cargo build --locked --examples`、`cargo fmt --check` 和 Rust diff 检查通过。

`python3 scripts/check-package.py` 从实际 `solaris-agent-0.1.0.crate` 解包，在源码目录之外运行默认 **3 项**、MCP **4 项**公开消费者测试，包含 timeline 分叉、固定旧页、关闭重开和原 ID 幂等。没有正式发布，也没有新增真实 provider/IAM/远端 MCP 或断电验收。根共同复测完成后已统一清理项目 target，释放 4.5 GiB，保留 Cargo.lock、分发包和全局缓存。

D-J02 仅收敛 node 的派生身份，不宣称一般冻结规则全部完备；当时发现的已采用 compaction 合法 summary 重绑定单列 [D-J03](../openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md)，D-J02 当轮只登记，后续独立实施记录见下。

## D-J03：compaction 两阶段固定规则（2026-10-27）

[本地 change](../openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/tasks.md) 在既有共同 validator 比较完整旧值：同值重复允许，未采用时只允许原样补首次 string replacement，采用后字段固定。首次 span、summary.result 与原子采用仍沿 `Stored::compact`，没有 typed compaction 实体或采用账本。

`adopted_compaction_rejects_rebinding_and_field_deletion` 的合法 S1→S2 回归先红，修复后 full/hot/各自 cold 拒绝所有字段的变更/删除、replacement 回退和新增字段；同值重复正常。`pending_compaction_only_adds_replacement_and_survives_reopen` 验证 pending 同值、夹带修改拒绝、保存 summary.result 后实际关闭/重开 Journal、首次采用与同值重试，旧原文 request/Arc 及采用后冷 payload 固定。分叉 fixture 扩展到共享 S1、A 的 S2 和 B 的滚动摘要；旧 span 不得改绑兄弟合法 summary。实际 read-only writer 失败候选包含 replacement 补写，提交失败后记录仍未采用；中间坏 span 即使尾部恢复原值，open/repair 仍拒绝。

公开 runtime 的在途摘要恢复、候选结果恢复、取消前未采用、合法压缩及原输入保留由 `tests/recovery.rs` 与现有完整回归覆盖。没有改变公开 API、HTTP、JSONL、schema、依赖或初始 0.1.0。

## D-J04：turn 来源身份（2026-10-27）

[本地 change](../openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/tasks.md) 在同一 validator 固定已绑定 input 的 turnId/requestId/submissionId，并核对 previous/candidate 的 turn 持有者。实际 `Pair` 回归先证实同正文新 alias 会让 full/hot/cold 的旧摘要来源身份改变，旧 Arc 保持原值；修复后拒绝该批以及同批双 alias、绑定身份更换/删除。queued 首次绑定、parsed/terminal 合法更新保持正常，不把整个 input 冻结，也不新增来源索引。

`same_content_turn_alias_preserves_frozen_input_identity` 覆盖上述边界、旧 Arc/当前/各自 cold payload 和 alias 坏中间行后尾部伪修复。两项 change 的源码集中在原 validator 与相应测试；TypeScript 同行对两条规则独立审查无阻断。

D-J03 与 D-J04 最终合并验证：`cargo test --locked` **127 项**（40 unit、84 integration、3 compile-fail doctest），`cargo test --locked --features mcp` **132 项**（40 unit、89 integration、3 doctest）通过。`cargo build --locked --examples`、`cargo fmt --check`、Rust diff、归档前原生 OpenSpec strict **3/3** 和相关 10 份文档本地链接检查通过。

`CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 python3 scripts/check-package.py` 从实际 `.crate` 解包至源码目录之外，默认 consumer **3 项**、MCP consumer **4 项**通过，包括公开 generation/workflow、timeline 分叉与固定旧页、关闭重开和原 ID 幂等。两个 change 已分别完成验收并由根任务统一归档，本地打包不构成正式发布；共同 40 组结果由根任务记录。共同复测后已清理 target 3.1 GiB，保留锁文件、分发包与全局 Cargo 缓存。以上是受控本地验证，没有新增真实 provider/IAM/远端 MCP 或断电证据。


## Provider/model 目录身份（2026-10-27）

[本地 change](../openspec/changes/archive/2026-10-27-use-provider-model-identity/tasks.md) 先于 usage 实施：ServerOptions.providers 替代 endpoints，角色 model 使用完整字符串，按首个斜线精确拆分。request.model 保存 selected key，payload.model 保存 wire 值；同 provider 别名或跨 provider 的相同 wire 不合并身份。授权、summary 和恢复使用原 key，恢复仍比较完整 provider 配置、工具与 implementation hash。

身份阶段原 127 项迁移回归与 3 项专项通过后再进入统计。最终 `tests/model_identity.rs` 验证共享 wire 的三条 key（含斜线 model id）、精确匹配/重复/provider 斜线拒绝、授权字符串与配置漂移阻塞；所有 tests、examples 和 consumer 已迁移。持久 validator 校验 frozen role 的 provider 部分与实际 provider id 一致，不能只按 model 后缀冒认另一个目录。

对抗审查还固定了无 attempt 的新 request 必需字段：requestRef/model/owner/purpose 缺失先在实际 full/hot/独立 cold 及统计上复现，修复后均拒绝。合法已准备但尚未登记 attempt 的 request 仍可返回空统计。历史手工测试数据显式补齐新字段，生产代码没有测试兼容条件、补身份或静默跳过坏 request。旧卷不隐式迁移，初始 0.1.0 与 Cargo.lock 不变。

## Token 与缓存统计（2026-10-27）

[本地 change](../openspec/changes/archive/2026-10-27-add-token-cache-statistics/tasks.md) 复用 Attempt.final_fields 和原 JSONL；事件按数值安全整数规范输入（1.0 同 1），按整个事件合并后验证。已确认值不改写/降级，字段缺失保持未知，五种计量之外的字段、无值确认及最终分项越界原子拒绝。Chat Completions 映射 cache_write_tokens，并仅在合法 usage object、空 choices 的帧确认实际字段；DONE/result 和业务成功不补 finalFields。

Session::usage 与 HTTP 使用完整物理 Records，覆盖全部分支与 loop 轮；请求的 selected key、purpose、owner、summaryFor 决定唯一 attempt 集合。Metric/cache/byModel/byPurpose 从同一快照计算，不保存累计账本。基础 read 使用空 sources、不带 model；公开 open 返回句柄，正文方法继续独立核对来源。HTTP 正常 open 预检后，在 usage 自身入口捕 Records/seq，等待 read 期间的新计量不会混入旧响应；交付前撤权、关闭及存储失效仍拒绝。

`real_loop_rounds_preserve_all_usage_and_namespace_the_same_scan_reference` 通过公开 loop/native end 实际执行两轮同局部 scan，分别选择 a/analysis 与 b/org/model：session 计 2 次/220 token，各 requestId 与其实际公开 ref 分别计 1 次/110，交叉 ref 返回 404，停止后冷读取相同。pure usage 单元覆盖 summary 继承源归属、空/未知/零、90% 命中与 10% 输入覆盖、明确零后 9%、分组排序和溢出；原生恢复/共同 timeline 另验证真实压缩请求的独立 purpose 与无重复消费。

`model_identity` 的其他公开回归覆盖基础数字读取在目录/实现/材料不可用时仍成功而 view 拒绝、invalid-usage 保留旧确认、断流保留最终 input/cacheRead、HTTP 400/404/503、授权等待后的固定快照、失权及关闭。Journal owned-guard 用例包含实际 usage 批次：await 被丢弃后完整行只保存一次，close 等待原所有者，旧 Arc 不变；非法归属或 final 值中间行不能被后来原值伪修复。

最终全部命令在隔离 worktree 执行，已剥离并发外部 delegation 工作，不修改原目录或其 target：

- `cargo test --locked`：**142 项**，46 unit、93 integration、3 compile-fail doctest。
- `cargo test --locked --features mcp`：**147 项**，46 unit、98 integration、3 doctest。
- `cargo build --locked --examples`、`cargo fmt --check`、Rust diff 与归档前 OpenSpec strict **3/3** 通过。
- `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 python3 scripts/check-package.py`：实际 `.crate` 解包至源码目录外，默认 consumer **3 项**、MCP **4 项**通过，均调用公开 UsageOptions/Session::usage 并保留 generation/workflow、timeline、重开与幂等断言。
- `python3 scripts/check-model-usage-contract.py rust`：公开 SDK/HTTP runner **23/23** 通过，覆盖安全数值、原子拒绝、null/zero、缓存分母、同 wire 身份、UTF-8 排序、cold/scope/HTTP 错误和读取不改日志。

对 TypeScript production 的模型目录、最终字段、facts 候选发布、范围投影与基础读取独立读审，并重跑其 15 项专项，无剩余阻断。Python 同行发现的 Rust 缺请求身份绕过已红绿修复。最终三语言共同脚本由根任务使用冻结 binaries 复跑并记账（65 组）；两项 change 由根统一按依赖归档，本地打包不是正式发布。隔离树 target 由根在共同验收后统一清理，锁与全局缓存不变。以上是受控协议、权限、文件和分发验证，没有新增真实 provider/IAM/远端 MCP 或主机断电证据。

## 受监督 conversation 委派验证（2026-10-27）

共同 change 为 [add-supervised-delegation](../../openspec/changes/archive/2026-10-27-add-supervised-delegation/tasks.md)，原生约束见 [native-runtime](../openspec/specs/native-runtime/spec.md)。本次沿现有 ToolCall、request、journal、Tokio 许可与提交资格增加三项生命周期工具及 ask/send；未新增公共消息服务或独立持久任务账本。

`tests/delegation.rs` 的 11 项受控测试覆盖 workflow/interactive 并行子项、单模型/工具许可下父级 idle 和子项 ask/send 唤醒、限深伪造调用、容量和稳定 key、局部失败、越级控制拒绝及子树取消、运行中 send 与 end 竞争、关闭重开复用原创建/观察、两次重开保留一次消息消费和同一冻结 ask payload。来源隔离分别验证 ask 的嵌套来源、send 被获准父级消费后的来源传播，以及受限收件方不能获得转发或通过 ask 绕过出生工具上限。主消息只公开原主历史和明确标记发送方的内部消息，模型 wire 不包含内部 sender/callRef 元数据。

最终命令和结果：

- `cargo test --locked`：**151 项**通过，含 11 项 delegation 专测、4 项 public API 和 3 项 compile-fail doctest。
- `cargo test --locked --features mcp`：**156 项**通过，含 5 项 public API 与可选 MCP 回归。
- `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 python3 scripts/check-package.py`：实际 `solaris-agent-0.1.0.crate` 解包至源码目录外，默认 consumer **4 项**、MCP consumer **5 项**通过。委派测试从 crate root 装配两种 channel，模型工具回执证明两个子项并行、限深工具隐藏和独立无工具 ask；不读取内部 journal。
- `cargo build --locked --examples`、`cargo fmt --check`、Rust 范围 `git diff --check` 通过。`openspec validate --all --strict` **3/3** 通过，包括同工作区原有模型身份/usage change。

公开 [`delegation_contract`](../examples/delegation_contract.rs) 从 stdin 接收 `{"kind":"workflow"}` 或 `{"kind":"interactive"}`。child 模型在双参与 barrier 同时进入后才放行；父级按 remaining IDs 继续事件观察直至两者完成，再执行一次 ask。stdout 只输出共同结果 JSON，供根三语言验收复用。usage 保留独立 ask purpose，并按原 submission 纳入 child 与 ask attempt。

这些是受控协议、权限和真实磁盘关闭重开测试；没有新增真实 provider/IAM/远端 MCP 或主机断电证据。本地打包不构成正式发布，初始版本仍为 0.1.0。项目 target 保留到根共同验收完成后清理，锁文件与全局依赖缓存保留。


共同验收后的最后一处 schema 边界修复：`delegation.targets={}` 保持合法配置，create 的 target 使用 `{type:"string",not:{}}`，避免空 enum 被 schema compiler 拒绝；非空目标仍使用 enum。`cargo test --locked --test delegation` 在该修复后 **12/12** 通过，包括空目标目录的 schema 编译与伪造创建拒绝。此前 151/156 全回归及 4/5 源码外消费结果不改写为此后重跑记录；本处按根协调只执行定点测试、格式及 diff 检查。

根共同委派 runner 与 workflow/HTTP 联测结束后，已执行 `cargo clean --target-dir target` 清理本项目构建产物，释放约 4.4 GiB；保留 Cargo.lock 和全局 Cargo 依赖缓存。

## 模型计量与受监督委派合并验收（2026-10-27）

本次在 main 合并已归档委派实现，保留模型身份与计量的完整 request 必需形状、provider 前缀绑定、原归属冻结、finalFields 原子确认及 full/hot/逐批 cold 约束。委派 targets 沿现有 role 锁定和精确目录解析；ask 的模型取目标 role，归属仍是发送方 conversation 与原外部 submission，sourceCommit/sourceCallRefs/targetConversationId 随请求固定。原 native 历史验收记录保持原结果，没有重建已归档 active change。

`tests/delegation.rs` 共 **13 项**。新增实际 workflow 用例证明根调查统计整个监督树及发送方 ask，同一 attempt 不重复；猜测 child 内部 key、conversationId 及其加前缀形式均不能成为调查入口。interactive 单模型/工具许可用例保存真实最终计量，验证主输入包含不同 turn 的 child 和 ask；rewind 至没有 turn 的 interactive-start 后旧分支计量仍在，后续输入独立，冷重开保持原数字。interactive 调查范围继续拒绝。Journal 对照另固定问答来源字段，full/hot/各自 cold 均拒绝重写。

公开 `delegation_contract` 使用 model/parent 与 model/worker 两个 selected key、同一 same-wire；每次 stream 报告最终 input=7/output=3/cacheRead=2。runner 核对 session/input/父调查监督树、worker 的两次 child 和一次 ask、独立 ask purpose、缓存分母、空目录/实现冷读取和查询不改日志；它同时用于 crate 源码外消费。

最终原目录验证：`cargo test --locked` **156 项**（46 unit、107 integration、3 compile-fail doctest）；`cargo test --locked --features mcp` **161 项**（46 unit、112 integration、3 doctest）。全部 examples 构建、fmt、Rust diff 及 current native OpenSpec strict **1/1** 通过。`CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 python3 scripts/check-package.py` 将实际 0.1.0 crate 解包到源码目录之外，默认 consumer **4 项**、MCP consumer **5 项**通过，含上述真实委派和计量断言。共同脚本由根任务统一记录；本次没有真实 provider/IAM/远端 MCP 或主机断电实验。target 保留到根共同验收后清理，Cargo.lock、版本和全局缓存不变。
## 委派审计补充（2026-10-27）

子项将父项最近闭合上下文的普通工具来源固定在 `materialSources`。该来源在后续 ask、send、create 中继续传递；校验要求引用存在、已有证据、来源工具处于子项出生工具与模型工具交集，并且来源提交早于创建。冻结 ask 的来源先展开为普通来源；系统协调工具与 end 不作为来源转交。

创建时以目标模型复核当前来源读取权和子项出生能力。运行中授权只聚合当前 conversation 自身已产生的证据，以及冻结材料、已消费消息和 ask 来源；不把父项后续的私有历史加入子项授权。observe 只读直接子项活动，不要求读取正文；`wait:false` 返回 `snapshot`，有待收消息的等待返回 `message`，其余完成条件返回 `completed`。send 只按接收方模型检查交付来源，不要求发送方读取接收方历史。cancel 在解析目标后、停止子树前再次检查工具授权，并为子树尚无结果或 stop 的模型请求保存 stop。

系统协调工具和 end 使用原 turn deadline，普通外部工具仍用 `toolTimeoutMs`。`tests/delegation.rs` 的定点回归覆盖窄权限出生拒绝与来源继承、父私有历史不阻塞子项 send/end 和父观测、empty observe reason、end 经慢授权超过 `toolTimeoutMs`、子树取消后的 request stop 在恢复后保留。

最终验证：默认 `cargo test` **159 项**（46 unit、110 integration、3 doctest），`cargo test --features mcp` **164 项**（46 unit、115 integration、3 doctest），委派定点 **16/16** 通过；修改的 Rust 文件 `rustfmt --check --edition 2024 src/core.rs src/delegation.rs tests/delegation.rs` 与 `git diff --check` 通过。共同 69 个场景均通过；源码外 crate consumer 默认 **4 项**、MCP **5 项**通过（由根协调验证）。本轮未清理 `target/`，由根任务统一清理。

## Session metadata 与静止删除（2026-10-29）

共同边界见根 `manage-session-metadata-and-deletion` change，Rust 约束见 [native-runtime](../openspec/specs/native-runtime/spec.md#requirement-rust-session-metadata-与静止删除入口)。`create_session` 以 `Option<Value>` 接收 metadata object，与首条 `init` 同批提交；重试保留首次值，省略时 view/list 不添加字段。`delete_session` 只检查归属和当前 delete 权限；active input、调用、子项或待调度 loop 返回 `session-busy`。成功删除先在 session state 锁内 rename 到 `sessions/` 之外，再失效旧 Runtime/Journal、移除 registry 并清理临时路径。一个独立生命周期 task 从授权后的收尾开始一直持有 `storage_gate`；取消调用方 future 不会跳过收尾，`AgentServer::close` 等待删除和清理结束。

`tests/session_metadata_deletion.rs` 的 7 项公开 API 回归覆盖 metadata 首次值、重复 business ID、授权读、冷重开、静止关闭态删除、旧 handle 失效、忙碌 loop/模型调用、旧 delete/submit 授权跨同 ID 重建。内部 lifecycle hook 的 2 项单测确定性地暂停 rename 后的清理，验证 caller abort 不丢 registry/cache 收尾，close 等待 I/O 后释放卷 owner。`tests/http_sessions.rs` 检查 metadata HTTP 首写、无效类型 `invalid-metadata`/400、DELETE 204 空 body 与 `Cache-Control: no-store`、重建及 Allow；`tests/metadata_deletion_consumer.rs` 只通过 crate root 公共 API 验证打包接口。

最终验证：`cargo test --locked` 和 `cargo test --locked --features mcp` 全套通过；`cargo fmt --check`、`cargo build --locked --examples` 通过。`CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 python3 scripts/check-package.py` 从实际 `solaris-agent-0.1.0.crate` 解包到源码目录外，默认 consumer **10 项**、MCP consumer **11 项**通过，含 metadata view/list、delete、404 与同 ID 重建。包版本保持 0.1.0，本地打包不是正式发布。Rust `target/` 保留至根共同验收完成后统一清理；没有新增真实 provider、IAM、远端 MCP 或主机断电验收。

## Conversation 同树 wait（2026-10-29）

Rust 复用 `conversation_observe` 和原 commit broadcast，不新增 wait tool、等待账本或后台任务。显式 ID 按当前 input 的有效 root turn 解析，省略 ID 保留直接 child 默认值。死锁图从原 Records 派生隐式 parent→未终结 child 收尾边和仍阻塞的 observe wait 边；候选图检查与首次 dispatch（`attempts=1`、`startedAt`）在同一个 session state 锁内。等待不持有 state/外部许可，通知 lagged 后重新读取提交状态；恢复重入原 call 不增加 attempt。创建回执携带目标的原始 `{conversationIds,wait}` 对象。

`core::delegation::wait_graph_tests` 固定自等、隐式 ancestor、兄弟互等、三方环、无环兄弟等待，以及 wait-any 命中终态或 caller 有消息时不产生边。`tests/conversation_wait.rs` 通过公开 SDK 创建两个 sibling，让 A 等 B、再让 B 反向等待 A；检查状态流暴露首次等待时间、反向调用通过普通 ToolCall 收到 `wait-deadlock` 和 wait-cycle details，且 create receipt 的原 wait 对象能直接作为真实工具参数。`timeline_contract_server` 增加与原 chat/flow 独立的 wait channel，根共同 runner 使用相同模型、target 和容量配置。

最终验证：`cargo test --locked` 与 `cargo test --locked --features mcp` 全套通过；`cargo fmt --check`、`cargo build --locked --examples` 通过。`CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 python3 scripts/check-package.py` 将实际 `solaris-agent-0.1.0.crate` 解包到源码目录外，默认/MCP consumer 均通过；两种 feature 下新的 `conversation_wait` 源码外用例各 **1/1** 通过，包含 self snapshot 拒绝、self wait 环路拒绝、兄弟互等、回执原对象和 deadlock details。包版本保持 0.1.0，本地消费不是正式发布。共同 HTTP runner 由根任务执行；Rust `target/` 保留给根共同验收后统一清理。
