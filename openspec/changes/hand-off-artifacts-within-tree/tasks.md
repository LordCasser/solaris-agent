# 实施与验收任务

## E 波汇合验收记录

- **差异 (a) 已统一。** 活动目标遇到不可确认授权，收件保留 `pending`，显式恢复会重新问询；明确拒收导致目标轮失败时，在该轮终态提交中将待收件标为 `discarded`。Rust 原来只处理关闭的子对话，现按收件绑定的 `targetTurn` 随终态处理；TS、Python 已有对应终态路径。三端均从真实已提交 `send` 行冷开，验证拒收、阻塞和恢复。[TS](../../../typescript/test/hand-off-artifacts.test.ts) · [Python](../../../python/tests/test_hand_off_artifacts.py) · [Rust](../../../rust/tests/hand_off_artifacts.rs)
- **差异 (b) 属于验证入口。** 同一发送方串行处理工具批次，原调用仍 `running` 时，模型尚未取得该调用的 `p1.`。TS 与 Python 截取真实 running 日志、在内部发送预检验证零问询零附件读取；Rust 的 `unclosed_producer_has_no_send_binding` 在无授权回调和文件依赖的解析函数验证 `artifact-not-found`。三端另从模型工具入口发送不可达引用，断言零收件。未闭合的同一生产者没有公开端到端证明。[Rust 解析与测试](../../../rust/src/core/conversation/delegation/message.rs)
- **Rust 两跳读页阻塞已修复。** `run_read_artifact` 用执行记录的根 `requestId` 核对已消费的交接。`two_hop_handoff` 在源码和解包后的 `solaris-agent 0.2.1` 上均通过。子对话连续读取两页并转发，父对话还原完整正文，各页绑定孙对话的原 `callRef`，业务工具与 formatter 各执行 1 次。交接专项 20/20 通过，全量 `cargo test --no-fail-fast` 共 139 个目标、1695 项通过，分发包的 3 个交接场景全部通过。以下 Rust 失败记录为修复前基线。[读页调用](../../../rust/src/core/tool/batch.rs) · [两跳用例](../../../rust/tests/hand_off_artifacts.rs) · [分发包消费](../../../rust/scripts/check-package.py)
- **复合故障验证。** TS、Python 的受控 provider 驱动孙 → 子 → 父；子连续读两页再转发，父从零偏移读到 `done`。两个收件及各页均核对孙的原 `callRef`，业务工具与 formatter 各 1 次。分别在第二跳 send 半行、父待消费及父首页后冷开，复核原子性、撤权拒收及显式恢复。父历史、父和子工具事实、下一轮出站，以及两跳完成后的压缩与召回，均验证原具体资源撤权的拒绝结果。另从消费前安全点 rewind，重试原引用返回 `artifact-not-found`。三端另分别验证孙原资源在子消费前被撤销，收件进入 `discarded`，内部消息未进入下一轮模型请求。Rust 的 `evidence_handoff` 还验证了单跳生产者正常结束后父轮仍可读完；含中转读页的组合场景停在上述失败处。

- **TypeScript、Python 全量。** `PATH=/opt/homebrew/bin:$PATH npm test` 在 Node 26.13.1 上为 2893 通过、2 跳过，`npm run check` 通过；`.venv/bin/python -m pytest -q tests` 为 2066 通过、1863 个 subtests 通过。最终两端的交接专项各 28 项通过。
- **Rust 全量。** `cargo test` 在 `two_hop_handoff` 失败后停止。`cargo test --no-fail-fast` 跑完 139 个目标，共 1693 项通过、1 项失败。随后新增的子消费前撤权用例及更严的终态同批断言经 E 专项复核，最终专项为 19 项通过、同一项失败。`cargo clean` 后确认 `rust/target/` 已清理、`rust/Cargo.lock` 保留。
- **分发产物证据。** `npm run test:package` 在源码外安装 `solaris-agent-0.2.1.tgz`，父轮读取 4 个完整页面；`.venv/bin/python scripts/check-package.py` 在独立 venv 安装 `solaris_agent-0.2.1-py3-none-any.whl`，父轮逐字节还原报告。两端分别核对业务工具及 formatter 各 1 次、冷开重放和撤权后的模型调用均为 0。`CARGO_NET_OFFLINE=true python3 scripts/check-package.py` 对解包 `.crate` 的 `child_handoff` 与 `cold_recovery_resumes_from_the_first_committed_page` 均通过，`two_hop_handoff` 读页失败，包检查退出 1。三份产物均为本地验收产物。
- **验收边界。** 旧 `sources[]` 日志由三端定向测试冷开，仍可读原内部消息。附件页两道门的明确拒绝由 E 专项验证；不可确认的交接消费另验为 `blocked`。目标终态与显式附件发送的并发竞争、无读工具目标收到交接的组合，以及两道读门各自返回未知的交接专项没有三端完整的公开入口证据，相关整项保留待验。
- **规范验证。** 根、TypeScript、Python、Rust 的 `openspec validate --all --strict --no-interactive` 分别通过 22、5、5、3 项。TypeScript 和 Rust 原生规范各修正一处本对话引用范围约束；Python 原文已按持久 `producerCallRef` 解析。共同 schema 与包版本映射留待发布。

本清单供 TypeScript、Rust、Python 三套原生实现分别执行。勾选任一语言任务前，须记录该语言从公开 SDK 到实际 provider 消息的观察、原业务工具与 formatter 执行计数、撤权与故障注入结果，以及源码目录外实际分发产物消费验证证据。前置依赖：[附件分页续读](../make-artifact-references-readable/tasks.md)（A 波）。

## 1. 三语言共用验收样例

- [x] 1.1 **E0 单资源 `prepared` 谱系撤权闭环**：子对话调用普通工具读取具体资源 R1（并留另一允许资源 R2 保持同 `sources` 标签），通过不带 `artifactRef` 的普通 `conversation_message(mode="send")` 将基于 R1 的结论发给父轮。在父轮消费前、消费后进入下一轮模型请求前、进入 W-05 压缩摘要前及终态读取前，分别撤销 R1 的具体 `prepared` 资源读取权（保留粗粒度 `sources` 允许）。断言消费/出站/摘要/历史/终态均拒绝或阻塞且零交付，R2 不受牵连；同时加载不含谱系字段的既有旧日志 `inbox:` 与已消费内部消息，断言按原 `sources[]` 语义向后兼容可读可恢复。
- [x] 1.2 **E1 同树显式交接与父轮完整续读**：用脚本 provider 驱动真实 `interactive.submit`（以及 `workflow` 调查委派）。子对话调用业务工具生成超长结果（覆盖同字节 `source=evidence` 与经 formatter 放大 `source=projection` 两种 `p1.`），经 `conversation_message(mode="send", artifactRef=...)` 交给父轮。父轮消费后使用已启用的 `read_artifact({artifactRef, offset, limit})` 分多页读完直到 `done=true`。断言完整还原写时展示文本，页 JSON ≤ 8192 字节且无“页的页”，原业务工具与原 formatter 全程各执行**恰 1 次**；验证子对话在交接后正常终结或被局部取消时，父轮在权限成立下仍可续读。
- [ ] 1.3 **严格归属与零存在性泄露**：分别构造跨 session、跨输入归属树（另一 `requestId`）、兄弟分支、`rewind` 至交接前安全点的新分支、尚未被目标消费（`pending`/`discarded`）的交接、未闭合/失败调用、裸 64 位旧引用、`mode="ask"` 携带 `artifactRef`、数组参数及未装配 `read_artifact` 的目标对话。断言跨树/跨分支/未消费/未闭合统一返回 `artifact-not-found` 且宿主授权回调问询次数为 0、正文字节 I/O 为 0；非法参数返回 `invalid-arguments`；未装配 `read_artifact` 的目标不因交接获得读工具。验证同树两跳交接（孙子 → 子 → 父）仍绑定最初真实原生产者。
- [ ] 1.4 **两道读门、撤权零交付与 B 波召回联动**：在父轮续读交接附件时，分别单独拒绝/不可确认第一道 `read`（`read_artifact` 操作 + 原产出冻结 `sources`）与第二道 `read`（原工具名 + 原 `prepared` + 同 `sources`），核对问询顺序、精确参数且第一道未过时不解开 `prepared` 附件、第二道未过时零目标正文读取。在父轮消费交接并续读后触发压缩与 B 波 `recall`，随后撤销原 `prepared` 资源，验证消费、续读、摘要、召回、历史读取与终态出站全链路零交付。
- [ ] 1.5 **失败、并发竞争与冷恢复**：覆盖 `send(artifactRef)` 与目标终态提交竞争（`target-finished`）、投递批次半写入崩溃（尾部修复无分裂状态）、投递已提交但回执丢失后冷关重开与显式恢复（复用原投递，不重投、不重跑原工具）、父轮消费前关闭与消费读过第 1 页后冷开续读第 2 页至 `done`、以及展示字节缺失/摘要不符（`artifact-unavailable` 503）与受信 `producerCallRef` 损坏/矛盾（`corrupt-session` 503）。断言打开与查询零派发，恢复后原业务工具执行计数恒为 1。

## 2. TypeScript

- [x] 2.1 在委派消息、状态、收件与回执模块实现 E0 原生产者谱系持久化（含旧记录兼容）与 E1 `send(artifactRef)` 参数校验、同树可达性检查及同批原子投递；同步更新 `factRead`、`requestMaterial` 与工具批续读解析以支持已消费同树交接与跨对话真实原生产者定位，并同步受影响模块 README 与语言规范。[原生规范](../../../typescript/openspec/specs/native-runtime/spec.md) · [委派消息](../../../typescript/src/core/conversation/delegation/message.ts) · [委派状态](../../../typescript/src/core/conversation/delegation/state.ts) · [委派工具](../../../typescript/src/core/conversation/delegation/tools.ts) · [事实授权](../../../typescript/src/session/factRead.ts) · [请求材料](../../../typescript/src/session/requestMaterial.ts)
- [ ] 2.2 新增/扩展公开入口对抗性测试覆盖第 1 节全部场景，在 `typescript/` 运行 `PATH=/opt/homebrew/bin:$PATH npm test` 与 `PATH=/opt/homebrew/bin:$PATH npm run check`。[委派来源测试](../../../typescript/test/send-source-closure.test.ts) · [附件续读测试](../../../typescript/test/artifact-continuation.test.ts) · [分支附件测试](../../../typescript/test/branch-artifact.test.ts)
- [x] 2.3 扩展独立 tarball 消费者覆盖子对话 `send(artifactRef)` → 父轮 `read_artifact` 续读 → 冷开与撤权零交付，在 `typescript/` 运行 `PATH=/opt/homebrew/bin:$PATH npm run test:package`。[包消费入口](../../../typescript/scripts/check-package.mjs)

## 3. Python

- [x] 3.1 在委派消息、状态、工具与附件读页模块实现 E0 原生产者谱系持久化（一并补齐 `_call_material` 在 `frozen` 存在时对 `producerCallRef` 的严格校验与旧记录向后兼容）与 E1 `send(artifactRef)` 同批原子投递、消费后同树跨对话续读与两道门复核，并同步受影响模块 README 与语言规范。[原生规范](../../../python/openspec/specs/native-runtime/spec.md) · [委派消息](../../../python/src/solaris_agent/core/conversation/delegation/message.py) · [委派状态](../../../python/src/solaris_agent/core/conversation/delegation/state.py) · [委派工具](../../../python/src/solaris_agent/core/conversation/delegation/tools.py) · [附件读页](../../../python/src/solaris_agent/core/tool/read_artifact.py) · [事实授权](../../../python/src/solaris_agent/session/fact_read.py) · [请求材料](../../../python/src/solaris_agent/session/request_material.py)
- [ ] 3.2 新增/扩展公开入口对抗性测试覆盖第 1 节全部场景，在 `python/` 运行 `.venv/bin/python -m pytest -q tests`。[委派来源测试](../../../python/tests/test_send_source_closure.py) · [附件续读测试](../../../python/tests/test_artifact_continuation.py) · [分支附件测试](../../../python/tests/test_branch_artifact.py)
- [x] 3.3 扩展独立 wheel 消费者覆盖同树交接续读、冷开与撤权零交付，在 `python/` 运行 `.venv/bin/python scripts/check-package.py`。[包消费入口](../../../python/scripts/check-package.py)

## 4. Rust

- [ ] 4.1 在委派消息、状态、工具、附件读页与请求材料模块实现 E0 原生产者谱系持久化（含旧记录兼容）与 E1 `send(artifactRef)` 同批原子提交守卫、消费后同树跨对话 `read_artifact` 续读与两道读门，不持同步提交锁等待 I/O，并同步受影响模块 README 与语言规范。[原生规范](../../../rust/openspec/specs/native-runtime/spec.md) · [委派消息](../../../rust/src/core/conversation/delegation/message.rs) · [委派状态](../../../rust/src/core/conversation/delegation/state.rs) · [委派工具](../../../rust/src/core/conversation/delegation/tools.rs) · [附件读页](../../../rust/src/core/tool/read_artifact.rs) · [事实授权](../../../rust/src/session/fact_read.rs) · [请求材料](../../../rust/src/session/request_material.rs)
- [ ] 4.2 新增/扩展公开入口对抗性测试覆盖第 1 节全部场景，在 `rust/` 运行 `cargo test`（及按需 `cargo test --features mcp`）。[委派来源测试](../../../rust/tests/send_source_closure.rs) · [附件续读测试](../../../rust/tests/artifact_continuation.rs) · [分支附件测试](../../../rust/tests/branch_artifact.rs)
- [ ] 4.3 扩展独立 `.crate` 消费者覆盖同树交接续读、冷开与撤权零交付，在 `rust/` 运行 `python3 scripts/check-package.py`，并在验证结束后按项目约定清理本项目 `rust/target/`、保留 `rust/Cargo.lock`。[包消费入口](../../../rust/scripts/check-package.py)

## 5. 跨语言验收与归档条件

- [ ] 5.1 对拍三语言从公开 SDK 到 provider 实际消息的交接轨迹、两道读门顺序、跨树/跨分支 `artifact-not-found` 零问询、单资源 `prepared` 撤权零交付、冷恢复计数（原业务工具与 formatter 恰执行 1 次）及三份源码外包消费证据；受控脚本 provider 验收与真实线上模型联调分别记录。
- [ ] 真实线上模型联调（受控 provider 的验收单独登记）。
- [ ] 5.2 运行根与三语言 `openspec validate --all --strict --no-interactive` 全部通过后，再同步更新[实施矩阵](../../../docs/implementation-matrix.md)、根/语言文档、模块 README 及统一评估的 schema/发包版本映射并归档。
