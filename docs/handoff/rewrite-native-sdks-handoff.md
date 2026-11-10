# Session Handoff — rewrite-native-sdks

生成时间:2026-11-03(会话交接)。**先读本文的"原则"与"当前状态",再动手。**

---

## 一、用户确立的最高优先级原则(高于任何 spec 与既有代码)

1. **内部服务,配置面无攻击面**。baseUrl 等声明由运维书写,不做字符级/取值集打磨。
2. **禁止实现任何校验特性**(无用户额外要求时)。包括防御性校验、取值集收敛、跨字段约束、过度 shape 检查。感到需要→**先问用户**,不要自行实现。
3. **优先功能,禁止过度防御与幻想攻击面**。攻击面只在模型产出与工具执行路径。
4. **根 spec 是旧实现的产物,只挖掘功能特性**。大量条款属过度防御/过度校验,**不得当作义务**。与原则冲突→报告用户裁决,不照做。
5. **重构意义优先**:完全按老 spec 实现就失去重构意义。
6. **一个 subagent = 一个可独立验收的行为**。不打包。任务书出现 `## 范围` 下 1..8 编号清单 = 太大,必须拆。
7. **任务时长预算**(实测时间主要在验收仪式而非实现):新增测试 ≤6、矩阵用表驱动;变异验证**不是** F 系列必需项(仅不变量/安全修复);参照阅读限"合同+一份参照";文档限两文件;验收=定向+交付前一次全量。
8. **禁止臆断**:发现"必须改既有断言"→停下报告,不擅自改。唯一的合理例外=断言固化了错误行为(需父级确认)。
9. **Review 发现的缺陷,派发前必须先用代码或测试反证一次**(本 session 主代误判过一次 `_current`,已撤回)。

---

## 二、当前验证状态(交接时实测)

| 语言 | 状态 | 命令 |
|---|---|---|
| Python | **390 passed / 255 subtests** | `cd python && .venv/bin/python -m pytest -q tests` |
| TypeScript | `tsc --noEmit` 干净;**`npm test` 324/324**;需 Node≥24(`PATH=/opt/homebrew/bin:$PATH`) | `cd typescript && npx tsc --noEmit` |
| Rust | `cargo check --all-targets` 干净(测试基线 349) | `cd rust && cargo test`(先 `cargo check`) |

环境事实:
- macOS **不支持 `ulimit -v`**(RLIMIT_AS)→ 内存防线靠 `timeout` + 驻防 monitor。
- TypeScript 测试必须 Node≥24(系统 node v22.12 缺 `node:sqlite`)。
- 所有 TS 任务用私有 outDir:`npx tsc -p tsconfig.json --outDir /tmp/ts-dist-<task>`,**禁 `npm run build`/共享 dist**。
- Rust 开发期**保留 `target/`**,交付前清理一次,保留 `Cargo.lock`。

---

## 三、本 session 最后未完成的改动(**接手第一件事**)

### 3.0 交接后状态已更新(TS F9-2 与 F10-2a-P 均在交接后完成)

~~交接瞬间 TS 树半写~~ **已解决**:TS F9-2 三派在交接后完成并自洽,`npx tsc --noEmit` 干净,`npm test` **324/324 全绿**。
- 若曾看到 `REWIND_KINDS`/`Session.closing` 两个 tsc 错误:那是在途快照,现已消失,无需处理。
- **重要坑**:`dist/` 里可能残留已删测试的陈旧编译产物(A14 回滚删了 `wire-usage-constraints.test.ts`,但 `dist/test/*.js` 仍在,导致 `npm test` 出现 4 个假失败)。清法:`rm -f dist/test/wire-usage-constraints.test.js dist/test/wire-usage-constraints.test.d.ts`,或直接 `rm -rf dist && npm run build`。

### 3.1 createdSeq clamp 跨语言修正(我直接改的)

我在主代直接改了两语言的 `createdSeq` clamp(纠正 Rust F9-2b 报告的跨语言分歧):

**已完成的修正(Python,已验证 390 绿)**:
- `python/src/solaris_agent/records/timeline.py` `_checked_base`:删除 `createdSeq > head.seq` 这条错误 clamp(保留 `baseSeq <= createdSeq` + 路径校验)。
- `python/src/solaris_agent/session/branches.py` `_commit`:`createdSeq` 改为**创建提交序号**(`receipt["commitSeq"]`),不再是截点 node 的 seq;docstring 已同步。
- 两个测试断言同步:`tests/test_timeline_commands.py:383`(改 `receipt["commitSeq"]`)、`tests/test_timeline_records.py`(删除 "created late" 变体)。

**未完成的修正(TypeScript,唯一剩余待办)**:
- `typescript/src/records/timeline.ts:260` 仍有同一条错误 clamp:
  ```ts
  if (base.seq > branch.createdSeq || branch.createdSeq > head.seq) throw corrupt();
  ```
  应删除 `|| branch.createdSeq > head.seq`(保留 `base.seq > branch.createdSeq`),注释参照 `rust/src/records/timeline/checked.rs:186-196`。
- **同时检查 TS F9-2 的 createdSeq 取值**:`typescript/src/session/timeline.ts` 的 `rewind` 若把 `createdSeq` 取成截点 node 的 seq(如 Python 原先那样),应改为**创建提交序号**;正确形态见 `python/src/solaris_agent/session/branches.py` 的 `_commit`(用 `receipt["commitSeq"]`)。
- 改完 `npx tsc --noEmit` + `npm test`(应 324 绿)。注意若删了测试要同步清 `dist/`。

**为什么这是对的**:根 timeline 合同「B 的 head 仍为 A3」——从 A3 分叉的新分支 head 继承 A3(seq 3),而创建它的提交是 seq 6,故 `createdSeq > head.seq` 合法且必然。Rust 已按此修正并留了完整注释。

---

## 四、特性进度矩阵

| 特性 | Python | TypeScript | Rust |
|---|---|---|---|
| F1 generation | ✅ | ✅ | ✅ |
| F2 持久化/恢复 | ✅ | ✅ | ✅ |
| F3 错误/停止 | ✅ | ✅ | ✅ |
| F4 interactive | ✅ | ✅ | ✅ |
| F5 工具 | ✅ | ✅ | ✅ |
| F6 workflow | ✅ | ✅ | ✅ |
| F7 委派 | ✅ | ✅ | ✅ |
| F7b workflow 委派 | ✅(F7 含) | ✅ | ✅ |
| F8 loop | ✅ | ✅ | ✅ |
| F9-1 timeline 记录层 | ✅ | ✅ | ✅ |
| F9-2 safePoints+rewind | ✅(已 review 接受) | ✅(待 review) | ✅(F9-2a + F9-2b,待 review) |
| F9-3 读路径过滤+continuation | ❌ | ❌ | ❌ |
| F10-1 压缩规则层 | ✅ | ✅ | ✅ |
| F10-2 压缩触发/提交 | ✅ F10-2a(待 review) | ❌ | ❌ |
| F10-3 压缩恢复续做 | ❌(F10-2b 未派) | ❌ | ❌ |
| F11-1 surface 纯投影 | ✅ | ✅ | ❌ |
| F11-2 观察接线 | ❌ | ❌ | ❌ |
| F8.5a 投递层统一 | ✅ | ❌ | ❌ |
| F8.5b 取消三参数+事务化打断 | 合同已立,实现 ❌ | ❌ | ❌ |
| F12 权限 | ❌ | ❌ | ❌ |

**在途 subagent(交接时,均已被用户停止)**:

| 任务 | 落盘状态 | 处置建议 |
|---|---|---|
| F10-2a-P 压缩触发与提交 | ✅ **已落盘并通过**(`core/execution/compaction.py` 217 行 + 6 项;`run_round` 单点接线;Python 390 绿)。**但仅 interactive 主 conversation 实际生效**:`closed_range` 只覆盖已终结 turn,调查/loop 轮在整个 turn 期间未终结 → 恒返回 None | 待 review + 需架构裁决调查的闭合边界 |
| TS F9-2 三派 safePoints+rewind | ✅ **已完成**(`src/session/timeline.ts` 384 行 + 6 项表驱动测试;tsc 干净;全量 324 绿) | 需按原则 review 后接受 |
| F9-2b-R Rust rewind | ✅ **已完成交付**(349 绿,6 变异全杀) | 接受 |

**Git 状态(交接瞬间)**:550 项变更 = 155 未跟踪 + 340 删除 + 41 修改 + 13 重命名删除 + 2 重命名修改。**未做任何 commit**(用户从未要求)。大量 `D` 来自重写时归档旧树(`python_old/` 等)与删除旧 openspec;接手时**不要** `git checkout` 恢复,那些是有意的。

---

## 五、合同文档索引(接手必读)

| 文件 | 内容 |
|---|---|
| `openspec/changes/archive/2026-11-10-rewrite-native-sdks/dispatch-discipline.md` | **派发纪律全文**:功能优先/冻结清单/时长预算/构建隔离/变异协议/静默死亡检测/并行瞬态失败。**最高可执行规范。** |
| `openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f9-timeline.md` | F9 合同:记录形状、归属判据(**seq 集合,非连续窗口,含 A4 反例**)、safePoints 响应形状分层、读路径 owner 映射、任务拆分 |
| `openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f85-delivery.md` | F8.5 投递层:五段机制、两种记录形态不合并、取消三参数、事务化打断 |
| `openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md` | **总台账**:每项状态、裁决记录、冻结清单、A/L 债务 |
| `python/openspec/specs/native-runtime/spec.md` | Python 语言层约束(24R/47S,已 validate) |
| `typescript/openspec/specs/native-runtime/spec.md` | TS 语言层约束(28R/56S,已 validate) |
| `rust/openspec/specs/native-runtime/spec.md` | Rust 语言层约束 |

---

## 六、已冻结(1.0 后打磨,不派发)

- A8 链剩余细节:点段/重复斜杠组合、host 位 `<>^|`、NaN 序列化(baseUrl 链**已整体降级为"声明期基本有效性"**,严格校验器保留为实现细节,不再产生任务)。
- A17 摘要章节识别三语言口径差异(Rust 整行匹配更严,保守方向)。
- L 剩余:队列满语义、blocked resume、双写窗口。
- A11 turn 归属表达统一。

## 六之二、交接后新完成、**待 review** 的三项

以下三份交付在 handoff 初稿之后到达,已核验落盘与验证通过,但**尚未按原则 review**:

1. **TS F9-2**(`src/session/timeline.ts` 384 行 + 6 项):safePoints/rewind/capabilities;tsc 干净、324/324。
2. **Rust F9-2b**(`src/session/branch.rs` 190 行 + 5 项):rewind;349 绿、6 变异全杀。
3. **Python F10-2a**(`core/execution/compaction.py` 203 行 + 6 项):压缩触发与提交;390 绿。

Review 要点(按本 session 原则):是否夹带校验特性、是否一个行为、是否复用而非重造、断言修改是否都有裁决依据。
已知需裁决的一处:TS F9-2 改了 1 条既有断言(`interactive.test.ts:63` view 形状加 `capabilities`),属 design-f9 §六 的有意扩展,可接受。

### 六之三、F10-2a 暴露的架构缺口(需裁决,非缺陷)

`compact_before_dispatch` 接在 `run_round`(主 turn/调查/loop 轮共用),但:
- `closed_range` 的合同是"只覆盖**已终结** turn";
- 调查与 loop 轮在**单次 turn 内**累积全部历史,该 turn 在其执行期间始终未终结;
- 实测 → `closed_range` 恒返回 `None` → **调查/loop 永远不压缩**。

即接线正确、能力只对 interactive 生效。**待裁决**:调查/loop 的闭合边界策略(候选:把"一次调查"视为可分的多段、或以 checkpoint 阶段为边界、或明确接受"调查不压缩"并在 spec 写明)。在裁决前**不要**为它加校验或改 closed_range 的合同语义。

其他两项(同任务报告):
- 预算未引入 `headroomTokens`/`keepRecentTokens` 声明字段(`H=0`、保留尾部 `B/4` 为常量);若需可配置属 `definitions/` 装配层变更。
- `context-overflow`(服务端返回)走既有模型错误路径,未接入同一条压缩路径。

## 七、已知遗留缺口(功能相关,非冻结)

1. **F9-2a `open_work_of` 漏一类忙源**(F9-2b 报告):只数 `input:` 记录,不数 `state.active`;已接纳未落 turn 的活动输入可能漏判。建议 F9-3 或独立小任务核实。
2. **A15 两处未接线**:`delegation/message.py` 的 ask 采样、`session.record_stop_unknown` 的取消路径仍不携带观测(Python)。
3. **A13 写侧键未切换**:Python `session.record_attempt` 与 TS `session.ts` 三处仍写旧键 `attempt:<ref>`(读侧已兼容)。**门禁:必须先于重试循环**(TS 侧记录为 A13-TS2)。
4. **F10-2 摘要请求的 purpose**:词表封闭为五种执行类;若需独立 `summary` purpose 组,需用户裁决。
5. **safePoints HTTP 派生字段**(branchId/commitSeq/requestId)留待 HTTP/适配批(design 七之三已裁决分层)。

---

## 八、过程教训(避免重犯)

1. **误判"静默死亡"**:判死必须**递归 grep 子目录**(Rust F9-1 实现在 `records/timeline/` 四文件 1149 行,我只 grep 了模块 re-export 文件 → 误判 → 浪费一次重派)。
2. **文件被清理 ≠ 工作作废**:F9-2-P 被杀时实现已完整(384 绿),**核验后接受**,不重做。TS F10-1/Rust F10-1 的首派则真的是 stub,需重派。区分靠**内容 grep,不是 mtime**。
3. **16:08 的 dist 被整体重写**:根因=某任务无 `--outDir` 跑了 `tsc`。纪律已扩到"任何任务(含跨语言核验)编译 TS 都必须私有 outDir"。
4. **76G/104G 内存事故**:变异摘除环检测守卫→依赖测试无限循环;超时被误读为"需要更久"而重跑;中断跳过恢复污染活树。纪律已立:变异只在 `/tmp` 副本、摘终止类守卫必带 `timeout`、超时=停止信号。
5. **我(主代)两次用反例推翻自己的合同文本**:连续窗口(vs seq 集合)、正向允许集(vs IDN)。写合同条款前先跑反例。

---

## 九、接手第一步建议

1. 跑三语言验证命令(第二节),确认基线。
2. 完成第三节的 TS clamp 修正(唯一已知未完成改动)。
3. 核验在途任务落盘(F10-2a-P、TS F9-2),能接受则接受。
4. 按特性矩阵继续:**F9-3(读路径过滤+continuation,三语言)→ F10-2(三语言)→ F11-2 → F8.5b → F12**。
5. 每次派发前读 `dispatch-discipline.md`;每完成一项更新 `tasks.md`。