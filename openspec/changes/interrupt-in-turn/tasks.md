# 实施与验收任务

## G 波三语言汇合验收（2026-11-22）

在 `main@1a3446d` 的合并工作树运行受控 provider、真实卷、参考 HTTP 与本地分发产物。三端均通过本次指定的公开行为对拍、存活子调查主链与未认领冷恢复。下列复合清单保留尚缺直接证据的子场景。

| 入口 | 实测结果与证据 |
|---|---|
| TypeScript | Node 26.13.1 的 `npm test` 为 2945 通过、2 跳过；`npm run check` 通过。`npm run test:package` 从源码外安装 `solaris-agent-0.2.1.tgz`（259 个条目），运行同一组公开 SDK 用例并校验安装后的声明。[主链与冷开](../../../typescript/test/interrupt-milestone.test.ts) · [并发与断点](../../../typescript/test/interrupt-in-turn.test.ts) |
| Python | `.venv/bin/python -m pytest -q tests` 为 2112 通过、1894 个子测试通过。`.venv/bin/python scripts/check-package.py` 在隔离 venv 安装 `solaris_agent-0.2.1-py3-none-any.whl`（147 个条目），以 `-I` 运行同一组公开 SDK 用例。[主链与冷开](../../../python/tests/test_interrupt_milestone.py) · [认领与恢复](../../../python/tests/test_interrupt_in_turn.py) · [停止分界](../../../python/tests/test_cancel_queue_order.py) |
| Rust | `cargo test` 为 142 个目标、1735 项通过；主链增强后 `cargo test --test interrupt_in_turn` 15 项通过。`SOLARIS_SUBMITTER_STDIO=1 cargo test --features mcp --test submitter_mcp --test interrupt_in_turn` 通过 15+2 项。`python3 scripts/check-package.py` 复用已有 `cargo package --locked --allow-dirty`，源码外解包 `solaris-agent-0.2.1.crate`（328 个文件），独立 consumer 运行存活 child 和真实进程硬退出恢复。脚本报告 example 排除及既有 dead-code 警告。[公开主链、硬退出与断点](../../../rust/tests/interrupt_in_turn.rs) · [包消费](../../../rust/scripts/check-package.py) |

### 可观察一致性对拍

| 判项 | 三端结果 |
|---|---|
| 入口与能力 | TS `submit(id, content, {mode:'interrupt', turnId, branchId?})`、Python `submit(request_id=…, content=…, mode='interrupt', turn_id=…, branch_id=…)`、Rust `submit_with_options` 加 `SubmitMode::Interrupt`。HTTP 首次 202，同 ID 换无效目标仍为 200；三个参考服务器完成后各重启，重投仍 200，原输入视图与用量相同，provider 调用增量为零。四通道仅 interactive 的 `interruptInTurn` 为 true。 |
| 错误顺序与作用域 | 同 ID 先经 read 判身份，新打断携带合法 submitter 为 400 `unsupported-capability`，对已无身份绑定的同 ID 带身份重投为 409 `submitter-conflict`。新 ID 形状与 submit 授权过门后依次为 `compaction-busy` 409、`stale-branch` 409、`turn-not-found` 404、`turn-mismatch` 409、`turn-finished` 409、`no-interruptible-answer` 409。同分支 head 在授权回调中推进且有未结工作时 `rewind-busy` 409；同压缩操作 ID 配不同 expectedHead 为 `compaction-id-conflict` 409。参考 HTTP 对三台真实服务发同一组请求，合计 17 组可观察结果一致。[HTTP 对拍](../../../scripts/check-http-contract.py) |
| 投递、说明与范围 | 真实慢 answer 先产生旧 partial 与 input=10。接纳后 partial 清空，输入是 `accepted`、`delivery=pending`、`progress.phase=pending`，保留 T，无 output。输入用量为零，按该输入读取主对话工具事实返回 `investigation-forbidden`。固定页只读到一次 `role=system`、`kind=interrupt`、`本轮回答采样已被打断。`，重开后旧游标指向相同 index。续采 payload 排除该槽。 |
| 子调查、计费与恢复 | 原业务工具执行一次，旧流尾的正文和工具零采纳。活 child 发送的发现排在更正用户消息前，父轮等待 child 完成；原输入与已认领更正共享唯一最终回答。旧 attempt 记一次 cancelled，续采另计 input=15、output=3，合计已观测 input=25、output=3。未认领冷卷查询和重投零派发，显式 recover 后才续采一次；已完成冷卷重投仍零派发。三端均实跑本地分发产物。 |
| 宿主额度与停止 | 三端公开 interactive 宿主限额与 configuration 面均有 `maxModelCalls`。根输入额度耗尽时认领前 `discarded/model-call-limit`，丢弃输入没有用量。整轮停止若先于认领则 `discarded` 且保留 T；若晚于认领则 `included` 共享终态。各端独立测试覆盖该分界；§1.3 所列同时争最后名额的精确交错仍单列。 |
| 实测差异及修复 | Python 参考 `/inputs` 原先拒绝 `turnId`，且输入 GET 漏投影归属字段；接线后与 TS/Rust 一致。公开 `find_input` 的材料读取原先在包含说明槽的主轮终态报 `corrupt-session`，现以快照中实际主 conversation ID 验证。Python 投影恢复对普通 queued/discarded 旧记录空 turnId 的支持。对齐同分支未结工作的 rewind 断言及四通道完整能力断言。另一次 generation deadline 测试在并行全量中先于 attempt 登记到期，定向及最终全量均通过。 |
| 合同合并 | 在临时复制的根规格上依次应用 B→F→G（3、4、4 个 delta），校验 B 的 recall、F 的 `manual-compaction` 归属与原场景、G 的两个 capability，合并后 12 项严格通过。根与 TS/Python/Rust 的 `openspec validate --all --strict --no-interactive` 分别通过 23/5/5/3 项。三个 native-runtime 在原通用 `result-unknown` 条款就地链接 G 检查点。 |

验收范围采用本地受控传输。真实慢模型、registry 发布、版本与 schema 映射、根 spec 同步和归档仍待发布流程。§1.2–1.6、各语言「§1 所有样例」及 §5.2 的复合项须按下方未勾的断言继续逐项取证；现有全量和包消费结果不能替代缺失的指定交错或组合。

## 1. 三语言共用验收样例

- [x] 本次里程碑必裁项。三端使用公开 SDK 复核目标轮、能力、身份冲突、pending 空用量/事实、唯一固定消息页、失效与续采计费、宿主及配置限额、认领前后停止；参考 HTTP 复核 202/200 与冲突优先序。详情及入口见上表。
- [x] 本次里程碑主链。三端分别覆盖存活 child + 慢 answer，以及已接纳未认领的冷卷。真实 HTTP 状态码在参考服务器测量；进程内 SDK 返回 Submission，包消费检查以重投、查询和派发计数判定。
- [ ] 1.1 从公开 `submit` 与 HTTP `/inputs` 核对四种通道能力矩阵、各输入格式、首次 202、同 ID 200、原身份读取及授权冲突。逐行验证[入口错误表](specs/interactive-channel/spec.md)，包括未知/child/旧轮、分支变更、已完成、手动压缩在途、无在途主 answer、同轮 attempt 在回调间切换。对每个拒绝断言未接纳输入、未取消旧流、未触发后续排队。
- [ ] 1.2 使用可控制流尾的 provider，在 `started` 前、正文／reasoning 已预览、`isActive` 已清而完整响应待提交、响应已存、工具批未配对、父 observe、子采样和摘要在途各边界与两个新 ID 竞争。同批核对 `pending`、精确失效决定、物理说明槽及已观测计量。注入追加失败、半行、确认丢失、停止信号丢失、流忽略取消和重复迟到回调。验证失效驱动返回 `null`，旧 attempt 仅结算一次、零 step、零旧工具动作、零旧回复，排空或隔离后新流可展示。
- [ ] 1.3 三语言从公开 interactive 宿主 `limits.maxModelCalls` 开放 `configuration.limits.maxModelCalls`，验证根输入固定默认/收紧值。认领前树额度已尽须同批关轮、打断 `discarded/model-call-limit`；认领后 child 与新逻辑 answer 争最后一个名额，至多冻结一个，限额终态由 included 输入共享。覆盖以下竞争。
  - 首个宿主回调前捕获分支、turn 与候选 requestRef/attempt；重入换目标，按同 ID 重放 → 形状与 `submit` 授权 → `compaction-busy` → `stale-branch` → `turn-not-found` → `turn-mismatch` → `turn-finished` → `no-interruptible-answer` 断言结果。拒绝新打断携带 `submitter`。
  - 满队列仍可打断；认领按物理接纳序合并 pending 和截点前 steer，截点后 steer 留待下步。仅 I 过期也续采，I 带 turnId 丢弃。累计至少两条 included 的请求 submitter 置空。验证新 answer 实际 started 前的另一个新 ID 不能合并或替换 pending。
  - 对拍 `queue=preserve/discard`、`interruptAndSend` 和到期与撤权同到：整轮停止优先，认领前 discarded 保留 turnId 且 preserve 不晋升，认领后 included 共享终态。确认局部取消只 abort 每次采样的子控制器，共享 `Submission.abort()` 与根输入 stop-unknown 调用数为零。
  - 使用存活 child 验证先消费 `send`/交接、再认领和续采。收紧期限须传给已运行的子采样及等待，父完成门仍等待后代有限收尾；父 `observe(wait=true)` 时验证零抢占。
- [ ] 1.4 记录 `R1`、`R2` 实际 provider 消息、冻结 ID/模型、工具与技能声明、原轮归属及额度。分别撤销基础提交权、冻结模型 execute、原来源和原 `prepared` 的 read，检验 403/503 零接纳、执行撤权失败、未知 blocked 及显式恢复。覆盖有身份 followUp 接纳后的打断、身份保护 MCP 工具零签发零出站、冷开后材料仍须取得当前读权。
- [ ] 1.5 用真实卷逐行覆盖[恢复矩阵](specs/session-service/spec.md)，记录各断点的认领、用户消息、冻结与实际派发次数、requestRef、额度和工具执行次数。冷开、查询与同 ID 重投均零派发；并发 recover、close 和整轮停止竞争时先裁决终态、停止与到期。
  - [x] 已生效未认领：补结旧 `cancelled`、唯一认领并续冻；认领半批仍按未认领，完整 pending 缺匹配决定报 `corrupt-session`。
  - [x] 已认领未冻结：零重复认领、零重复插入，直接冻结一次。
  - [x] 已冻结且零 attempt：复核绑定、当前材料与 `execute` 后按原 `requestRef` 首次派发，不重冻、不双扣额度。
  - [x] 已登记 attempt 且无权威结果、无新失效决定：入口 `execute` 被拒保留检查点，不写 `result-unknown`；获准恢复后按 `result-unknown` 收尾，零重发。
  - 在成功批与工具声明之间断电，验证私存候选的顺序、provider 调用 ID、名称与参数，恢复后零重采样、只声明一次。已声明时按原调用配对，不重做可能已有副作用的调用。
- [ ] 1.6 核对全卷连续物理消息槽及与失效决定的双向关联；分页与 watch 重连从同一 index 只读一次固定说明，模型、摘要、召回、压缩及 original↔wire 来源均排除该槽。核对原/打断输入及冷开进度，只有投递 `status === 'included'` 且 attempt 有效才发布模型 delta。消费旧流延迟事件，旧正文和工具调用均不可读；在 rewind 授权回调后制造 pending，最终复核须返回 `rewind-busy` 且零安全点。比对 `activity`、`usage`、`whenIdle`、`rewind`、`rebind` 与 F 互斥；从 T 前后安全点分叉，核对祖先说明、消息位置、用量不重计。按[用量样例](specs/usage-statistics/spec.md)验证完整/不完整计量、pending 空范围与 included 重叠范围。

## 2. TypeScript

- [x] 2.1 在 `defineInteractiveChannel` 接受宿主 `limits.maxModelCalls`，按已有 configuration 合同冻结宿主上限与每输入选择；从公开 SDK 验证认领前额度耗尽。接入会话准入、交互主驱动、流观察与恢复投影，更新参考 HTTP `/inputs` 与受影响模块 README。
  - [ ] 在同一个受控交错中，验证认领后新逻辑 answer 与 child 争用最后一个冻结名额。[原生合同](../../../typescript/openspec/specs/native-runtime/spec.md) · [会话](../../../typescript/src/session/README.md) · [主轮执行](../../../typescript/src/core/execution/interactive/README.md)
- [ ] 2.2 用可重入授权回调、可延迟的流与真实持久提交执行 §1 所有失败/恢复样例；记录消息、用量、等待与取消轨迹。在 `typescript/` 以 Node ≥24 运行 `PATH=/opt/homebrew/bin:$PATH npm test` 和 `PATH=/opt/homebrew/bin:$PATH npm run check`。[现有验收](../../../typescript/test/README.md)
- [x] 2.3 扩展并运行 `PATH=/opt/homebrew/bin:$PATH npm run test:package`，在源码目录外安装 tarball，仅从公开入口执行第 5 节主链。[消费程序](../../../typescript/scripts/check-package.mjs)

## 3. Rust

- [x] 3.1 在 crate 公开输入选项、会话提交与恢复、模型任务与活动读取接入合同。保证提交守卫和等待外部采样的生命周期独立；更新参考 HTTP 与受影响模块 README。[原生合同](../../../rust/openspec/specs/native-runtime/spec.md) · [会话](../../../rust/src/session/README.md)
- [ ] 3.2 用并发提交、延迟结束的采样任务和真实日志断点执行 §1 所有失败/恢复样例，并记录外部调用计数。在 `rust/` 运行 `cargo test`；涉及 MCP 断言的路径用 `cargo test --features mcp` 覆盖。[现有验收](../../../rust/tests/README.md)
- [x] 3.3 在 `rust/` 运行 `python3 scripts/check-package.py`，源码外使用实际打包 `.crate` 执行第 5 节主链，完成验证后按项目约定清理本项目 `target/` 并保留锁文件。[消费程序](../../../rust/scripts/check-package.py)

## 4. Python

- [x] 4.1 在 SDK 输入参数、交互驱动、采样取消/排空、持久认领与读取面接入合同；更新参考 HTTP 与受影响模块 README。[原生合同](../../../python/openspec/specs/native-runtime/spec.md) · [会话](../../../python/src/solaris_agent/session/README.md)
- [ ] 4.2 以取消后仍返回内容的流、重入回调、并发恢复及真实卷断点执行 §1 所有失败/恢复样例，核对没有迟到发布或无人结算任务。在 `python/` 运行 `.venv/bin/python -m pytest -q tests`。[现有验收](../../../python/tests/README.md)
- [x] 4.3 在 `python/` 运行 `.venv/bin/python scripts/check-package.py`，源码目录外安装 wheel，经公开 API 执行第 5 节主链。[消费程序](../../../python/scripts/check-package.py)

## 5. 汇合、包消费与归档

- [x] 5.1 三种实际分发包各以“主轮已完成一次取证 → 存活 child 与慢 answer → 指定 T 打断并重投 → 同轮续采 → 等子调查收尾 → 唯一最终答案”为主链，加入至少一个接纳已生效、未认领的冷开恢复。核对两次主 answer 的身份及各自用量、旧草稿不可见、原工具一次、迟到工具零次、所有已纳入输入同 turn 同结果。受控 provider 的验证证据见上方各语言验收行。
- [ ] 真实慢模型联调；与受控流采样分开记录。
- [x] 5.2 对拍三语言参考 HTTP 接纳与重投状态码、错误优先序，核对原生公开输入投递与认领、messages 说明及分页、activity/usage。临时副本按 B→F→G 试合并，严格验证 12 份规格，核对 B 的 recall、F 的手动压缩归属与原场景，以及 G 合并后的两个 capability。
  - [ ] 按[交叉影响表](design.md)逐个组合 G 与 A–F、主轮最终回复、可信提交者及模型绑定，补齐与分支视图相关的三端联合证据。本轮全量及包消费覆盖相邻功能，G 主链直接覆盖子收件、最终回复、提交者拒绝与 F 忙态。
- [x] 5.3 在根及三语言项目运行 `openspec validate --all --strict --no-interactive`，更新[实施矩阵](../../../docs/implementation-matrix.md)。
- [ ] 发布与归档。三语言实现、失败恢复及包消费均有证据后，同步现行共同 spec 及发布文档，按实际发布统一递增包版本、登记独立 schema 映射并归档。
