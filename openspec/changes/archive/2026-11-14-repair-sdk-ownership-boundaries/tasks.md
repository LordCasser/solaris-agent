## 第一批 协议事实

- [x] TypeScript/Python/Rust 保留明确停止原因；非 length 的旧式 function_call 拒绝；TS generation 同步拒绝 stop 夹带工具调用。
- [x] 源码复核 core 的拒绝路径不会创建工具派发批次，length 和已生效 stop 的优先级保持。
- [x] 调整现有协议测试中固化旧 stop/legacy 行为的断言，并增加真实 wire 零工具派发反例。
  - 2026-11-13 复核：旧断言只存在于 `archive/typescript_old/test/protocol.test.ts`，当前树无此问题。
  - 2026-11-14 **原表述已被裁决取代**：`fix-stop-tools` 先按「普通停止夹带完整工具调用 → `invalid-stream`、零派发」三语实现（`bb7a1c5`/`dc52eaf`/`f795848`），但独立审查用真实 provider 证据（vLLM PR #25054、`llm_chatgpt` changelog）证明合法工具轮次会以 `finish_reason: stop` + 完整结构化调用到达，硬拒会误伤。合同随即反向修订（`acdf42e`）：**结构完整 → 归一化为工具轮次并派发；结构不完整 → `invalid-stream` 且零派发**。三语已按修订实现（`8960915`/`358cac8`/`0571acd`），并有真实 wire 反例覆盖两种分支。因此本项按**修订后**的合同验收，不再要求「零工具派发」的绝对反例。
- [x] 三语言原生与共同协议验收。
  - 2026-11-13：范围即上一条的三语原生红→绿；共同协议 runner 已不可运行（见 `scripts/README.md`），不得以「重跑共同检查」代替。
  - 2026-11-14 勾选：上一条三语红→绿已完成（`8960915` Python / `358cac8` TS / `0571acd` Rust，按 `acdf42e` 修订后的合同各覆盖「结构完整→归一化派发」与「结构不完整→`invalid-stream` 零派发」两种分支）；共同协议 runner 的不可运行状态不变，不以重跑代替。

## 第二批 原输入与前缀

- [x] TS 原输入/调用/请求归属集中在 session-records，委派读取包含 input 冻结的 skills。
- [x] Python/TS/Rust 新 interactive 输入按原 input binding 构造模型前缀，原截取范围不随新 knowledge 数量变化。
- [x] Python/TS 公开消息使用持久公开身份；ask、压缩复用原历史边界。
- [x] TS/Python 保留回答的来源按各原输入 binding 计算；Rust 已有同类检查，源码核对后保持。
- [x] 模型消息投影移到各语言现有 history；Rust 绑定解析移到 session_configuration，Python 材料选择复用纯函数。
- [x] knowledge 0↔1/多条、有无 configuration、旧来源撤权、真实 payload、旧冻结 request、ask、压缩、rewind、冷开验证。
  - 2026-11-13 复核**已覆盖**：选择冻结与冷开（三语 `admission-configuration` 的 `a new input dispatches its own selection`、`a later round keeps the admitted selection`、`a cold reopen dispatches the selection its inputs fixed`）、rewind 继承（`a rewind branch inherits the cut point layer`）、rebind 只影响后续（`clear and rebind only affect later inputs`）、未声明 configuration（TS `a channel that declares no configuration stamps no selection`、Rust `an_undeclared_configuration_writes_no_selection`）、派发前撤权（三语 `source-window-final`）、技能快照冷开（三语 `skills` 的 open/recover/rebind）。
  - 2026-11-14 **补齐三项缺口，三语同形**：① knowledge 条数不改变历史前缀长度；② 已保留回答的来源含 `skill:<旧 id>`，当前选择去掉该技能并拒绝 `read` 时读取被拒且问询带上旧 id；③ 未声明 configuration 时接纳记录不写 selection（Python 此前独缺）。
  - 三条都是**行为本就正确、只补可失败测试**：TS `test/knowledge-prefix-sources.test.ts`（`6e4a34d`）、Python `tests/test_knowledge_prefix_sources.py` 与 `test_admission_configuration.py`（`4fdf378`）、Rust `tests/knowledge_prefix_sources.rs`（`150e3e4`）。
  - **能失败的验证**（每语各做一次变异并还原）：把技能消息插进冻结前缀 → 前缀长度断言红（TS `2 !== 1`、Python `2 != 1`、Rust `left: 2 / right: 1`）；让来源解析返回空 → 撤权问询断言红（`sources []`）。
  - **不变量**（后续改动须守）：历史前缀 = 持久化历史的一次投影，knowledge 只能成为协议副本末尾的 `skill:` 后缀，不得进入冻结 `messages`；`response` 的读取必须问冻结请求上的 `skill:<id>`，不得改问当前 knowledge。
  - 全量：TS 2502、Python 1632／1795 子例、Rust 1430／1442（mcp）。

- [x] 三语言原生与共同协议验收。
  - 2026-11-13：范围即上一条的三语原生红→绿；共同协议 runner 已不可运行（见 `scripts/README.md`），不得以「重跑共同检查」代替。
  - 2026-11-14 勾选：上一条三语红→绿已完成（TS `6e4a34d`、Python `4fdf378`、Rust `150e3e4`，每条都做过变异验证，证明测试会失败）；本条只剩「更新最终验收证据后归档」，该末项已勾选并归档。

## 第三批 加载与关闭所有权

- [x] Python/TypeScript 全局门只协调结构操作与任务登记，单 Journal 冷加载/初始化不持全局门；Rust 共享读锁路径经源码核对保留。
- [x] recover 捕获原对象及装载时初始化状态，create/delete/close 保留身份与受控 I/O 所有权。
- [x] resume 登记随共享 task 完成清理；MCP 初始化取消关闭已进入资源。
- [x] 纯源码推演同 ID 创建/删除/重建、等待者取消、close 与 gate/key/storage 锁顺序，修正 close 持 gate 等待删除任务的死锁风险；TS session close 等待恢复与执行任务全部收尾再报告失败。
- [x] 原冷加载阻塞探针、创建持久回执、recover 原对象门闩、删除失败/重建/close、重复取消验证。
  - 2026-11-13 复核**该项已过时**：探针针对的 `_storage_gate` / `_finish_io` 与共享 resume 任务表只在 `archive/python_old/`；现行 `recover()` 只遍历已登记 session，不扫描目录。删除失败与同 ID 重建由三语 `session-management` 的 `delete_interrupted_cleanup_does_not_revive`、`delete_quiescent_clears_files_and_does_not_revive` 覆盖；创建回执由 `create_idempotent_returns_first_metadata` 覆盖；Python close 失败隔离由 `test_server_close_finishes_cleanup_after_a_session_failure` 覆盖。不要再按旧探针验收。
- [x] 三语言原生、共同合同、实际分发包消费；更新最终验收证据后归档。
  - 2026-11-14 验收证据：三语全量 Python **1632 passed / 1795 subtests**、TS **2502 passed**、Rust **122 目标 / 1430 passed**（`--features mcp` **1442 passed**），全部零失败；共同合同侧以各语言 `openspec/specs/native-runtime` 指向根 spec 的方式保持一致，共同协议 runner 已不可运行（见 `scripts/README.md`），不以重跑共同检查代替；实际分发包消费在源码目录之外验证——三语各自 `npm pack` / wheel / `cargo package` 的产物在 `/tmp` 隔离目录内**只经包根入口**完成 define → create server → createSession → submit → wait，终态均 `completed`（TS tarball 的打包缺陷已由 `demote-http-delivery` 的 `files` 修复一并消除）。
  - 归档：2026-11-14 → `openspec/changes/archive/2026-11-14-repair-sdk-ownership-boundaries/`。

## 本轮状态

2026-11-13：上表 5 项已按当前代码逐项复核，结论见各条目下的子项；第 4 项凭证据勾掉，第 1/2/3/5 项仍需实际验证。

2026-11-02：用户明确暂不测试。本轮未运行测试、探针或构建，历史 488/387 等结果不作为这些新补丁的验证证据。静态检查包括 Python AST 解析、TypeScript `tsc --noEmit --incremental false`、Rust rustfmt stdin 解析（不写文件、不编译、不生成 target）及 `git diff --check`。实现与静态复核完成不等于行为验收通过。

Rust 工具 close 跨 timeout/abort 的资源所有权、TS SSE 写出、错误 body 分块、Tool schema 可变定义、Journal 校验和冷重放等剩余项按原审查独立处理，不混入本 change。
