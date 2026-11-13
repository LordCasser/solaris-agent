# Tasks

## 批次 1:出包与移动(执行中,2026-11-02)

- [x] TypeScript:done(receipt.created + journal 只存 5 字段持久回执;11 处引用改道;pack 48 files 无 http;tsc 0 错;--experimental-sqlite 388 tests 中 http/rewind 全过)
- [x] Python:done(rewind 返回附加 created,HTTP 体不含;16 文件改造;pytest 488/0;wheel 无 http;timeline/model-usage 共同合同 runner 复验过)
- [x] Rust:done(router/main 拆分,use 全改 solaris_agent 公开路径;axum→dev-deps;6 测试 include! + 计划外 2 个 examples 引用处理;cargo test 227/0、mcp 232/0 在停止测试指令前完成)
- [x] 验证:三语言基线逐条一致(全部在用户停止测试指令之前执行;import 已出包符号确认失败)。
- 备注:TS coder 标记根 spec timeline-branches:213 rewind 响应条款滞后(批次 2 一并处理);Rust 标记 scripts/check-http-contract.py:124 旧路径失效(批次 3);rust/target 因后续大改保留缓存未清理;check-package.py(Rust 侧)已改未跑。

## 批次 2:根 spec 条款迁移

- [x] spec 条款迁出:37 处 HTTP/SSE 已逐条处理(9 个 spec:session-service 17、interactive-channel 4、multilanguage-sdk 4、usage-statistics 3、tool-conversations 3、timeline-branches 3、loop-channel 1、generation-channel 1、workflow-channel 1);路径、状态码与 SSE 事件迁入 [参考交付层](../../../docs/design/delivery-reference.md),标注原出处与"不构成 SDK 验收门"。复核:`grep "HTTP\|SSE" openspec/specs/*/spec.md` 零命中,12 个 spec 计数全 0,Requirement/Scenario 数与改前一致。
- [x] 剩余条款改原生表述:整句删除 6 条(rebind、activity+events、responses、delete、context、usage 预检查),其余改为观察流/观察事件/观察入口/读取/`result.error`/传输成功。语义保留:delete 仍要求 SDK 提供对应操作并检查当前 delete 权限、忙碌时 `session-busy` 拒绝且不隐式取消;rebind 仍要求当前 configure 权限与冲突拒绝;活动与输入观察仍只读、不启动或恢复工作。
- [x] 三语言 native-runtime spec 同步:三份头部"公开 HTTP 资源与字段"→"公开 API 字段";TS"HTTP 成功"→"传输成功"、观察增量的来源注记改为 HTTP/SSE 交付归使用方;Python/Rust"活动或 SSE"→"活动或观察流"。模型协议 SSE 帧、历史来源注记与"交付归使用方"表述按原样保留。
- 备注:参考实现一栏(delivery-reference 映射表逐行指向各语言 `examples/` 参考实现的具体代码位置)仍未做,由后续任务补。根 spec 仍有无 HTTP/SSE 字样的传输残留,不在本批 37 条内,建议作为后续单项:timeline-branches 入口表其余行(`GET /safe-points`、`POST /rewinds`、`POST /inputs`、`POST /cancellations`、`GET session`、`GET /messages`)及其 400/404/409 状态码;session-service 的 `/404`、`409`、`503`;session-configuration 的 `GET`/`PUT /channels/:channel/sessions/:sessionId/configuration` 与 `PUT 返回 403`;usage-statistics 的 `GET /channels/{channel}/sessions/{sessionId}/usage`。

## 批次 3:合同 runner 与断言

- [x] 8 个 HTTP 相关 runner 改挂参考实现或标注参考契约 —— 采「标注参考契约」：17 个 runner 中只有 `check-http-contract.py` 仍可运行（参考交付层夹具，需 Node ≥24）；其余 15 个驱动的夹具程序已随 2026-11-10 重写归档。分类与原因见 [scripts/README.md](../../../scripts/README.md)，并在 [实现矩阵](../../implementation-matrix.md) 顶部加证据时效说明。
- [x] 原生语义断言补位(状态码映射/SSE 断连语义中原生部分) —— 两半都有原生证据：①**状态码映射**：三语 65 个码逐条对照，52 个有效值一致；7 处源码分歧中**只有 `invalid-workflow-call` 宿主可见**（Rust 409 vs TS/Python 400，且 Rust 自身在 `admission.rs` 与 workflow 上下文之间不一致），已统一为 400 并加两条断言（`workflow_phase_gate.rs`、`admission.rs` 各一条）；其余分歧的 status 在到达宿主前被丢弃，已登记为不外泄的实现差异。②**SSE 断连语义**：`python/tests/test_stream_error_frame.py`、`typescript/test/stream-error-frame.test.ts`、`rust/tests/stream_error_frame.rs` 三语各自覆盖流内 error 帧分类与有界诊断，另有 `output-stream-limits` 三语覆盖输出上限。
- [x] 实现矩阵登记口径更新 —— [docs/implementation-matrix.md](../../implementation-matrix.md) 头部已加「证据时效」段：历史条目引用的 runner 多数已不可运行，数字是**当时的**记录；当前可运行者只有参考交付层检查，且它不是 SDK 验收门；三语同形证据以原生全量套件、参考层检查与独立审查为准。

## 批次 4:验收与归档

- [x] 三语言全量绿;分发包外消费验证(包内无 http、examples 可编译运行) —— 2026-11-14 复验（`HEAD=d61118b` + 打包修复 `8ae9d05`）：三语全量 Python **1632**／TS **2502**／Rust **1430**（mcp **1442**）零失败；三语分发包各在 `/tmp` 隔离目录内**只经包根入口**完成 define → create server → createSession → submit → wait，终态均 `completed`；Python wheel 与 Rust crate 通过「包内无 http」，**TS tarball 起初不通过**（含可直接运行的 `dist/examples/http-server.js`），已由 `files: ["dist/src"]` 修复：**936 文件 / 2,469,753 B → 238 文件 / 482,774 B**，且隔离消费复验仍通过（`dist/src/core/prompts` 围栏资产被实际读到）。三语 examples 均能构建启动，未带 token 返回 `401`/`unauthenticated`。证据见本文件下节「源码外分发包消费复验」。
- [x] docs(02-api.md、各语言 architecture/development)同步 —— [docs/design/service/02-api.md](../../../docs/design/service/02-api.md) 头部已声明「SDK 本身只交付进程内原生 API；HTTP 路由、认证与部署归使用方」，§2.2/§2.4 明确为**参考交付层**形状；三语 `README.md` 均写明「对外 HTTP 路由、认证、部署归使用方，SDK 只提供进程内 API」。
- [x] 归档登记 —— 2026-11-14 归档至 `openspec/changes/archive/2026-11-14-demote-http-delivery/`；`docs/implementation-matrix.md` 中指向本 change 的路径已同步（`scripts/README.md` 未引用本 change，无需改动）。

## 参考层对齐结果与残余分歧(2026-11-12)

三语参考服务已按 `docs/design/delivery-reference.md`「三语参考实现必须逐字一致的投影形状」对齐并各自验证:
`check-http-contract.py <lang>` 与 `<lang> <lang>` 均输出 `15 observable results match`。**Python 与 Rust 的 15 项结果完全相同**;TS 因并行任务正在改 `typescript/src`、主工作区 `npm run build` 暂时失败,改用 `git archive HEAD` 快照验证通过,待 `src` 落定后由父代重跑全量比较。

已对齐项:401 → `unauthenticated`;错误体只含 `code`(去掉 `message`);接纳回执固定 5 键且 `progress.phase` 钉在接纳瞬间 `accepted`(不再返回前重读,否则模型快时会变成 `generating`);输入视图显式投影 `commitSeq`/`contentVersion`,`error` 只含 `code`。

**规范未覆盖、runner 未比较、本轮不修的残余分歧**(三者都是参考层,不是 SDK):

| 项 | Python | TypeScript | Rust |
| --- | --- | --- | --- |
| 会话列表信封 | 裸数组 | `{items:[...]}` | `{items:[...],nextCursor:null}` |
| 报文上限 | 1 MiB / `payload-too-large` | 128 KiB / `body-too-large` | 128 KiB / `body-too-large` |
| 非 JSON 报文 | 400 `invalid-json` | 415 | 415 |
| `createdAt` 精度 | 微秒 | 毫秒 | 毫秒 |
| `GET .../inputs` 列表 | 405 | 405 | 405(文档路由表列了该 GET,实现均未做) |
| SSE 帧内 InputView | 原样透传(失败时含 `message`/`details`) | 同 | 同 |

处置:**不追平**。参考层是「可复制修改的样例」,不是合同;runner 只比较它实际断言的那些字段。若将来要收成合同,须先在 `delivery-reference.md` 补条目再改三份实现。SSE 帧内是否也去 `message` 同理,需三语一起定。

## 三语参考层跨语验收(2026-11-12)

```
typescript: HTTP, SSE, cancellation and SIGKILL recovery passed
rust:       HTTP, SSE, cancellation and SIGKILL recovery passed
python:     HTTP, SSE, cancellation and SIGKILL recovery passed
3 implementations: 15 observable results match
```

三份独立实现的 15 项可见结果**逐字段相等**,退出码 0。这是参考交付层的验收判据,不是 SDK 验收门。

同时确认:参考层回归断言已改为合同形状——崩溃中断的请求恢复后是 `failed/result-unknown`、attempt 仍为 1 条 `pending`、provider 调用数保持 1。原断言(要求自动重发原冻结请求、`attempts==2`)依据的是归档实现的旧语义,与 `generation-channel` 的「可以重发」MAY 条款及本仓库「已判定失败不得重新采样」的现行立场不符,已更正。

## 两方辩论后的剩余项裁决(2026-11-12)

把两路评审的剩余建议互相抛出后,冲突收敛如下:

| 项 | 结论 | 关键理由 |
| --- | --- | --- |
| MCP 装配错误回显启动参数 | **做**(三语已落地) | 两方一致:原始异常文本是真实问题。命令的去留由架构裁决——用宿主声明的 `name_prefix` 代替命令拼接,无需新字段 |
| `replay` 三语不一致 | **做**(Python/Rust 已落地) | grok 首提;sol 承认上一轮漏了。TS 本来就是正确形状 |
| `implementation.compatible` 只比声明摘要 | **暂不改 API** | grok:代码已证明,缺的是回调的稳定身份,现在加字段等于发明版本号;sol:先跑反例再决定。两方都不主张现在加字段 |
| Python 缺 `Protocol`/`py.typed` | **推迟** | sol 主动撤回「必须依赖非公开路径」的论断,并给出宿主用标准库 `Protocol` 标注回调的做法 |
| `server.recover` 改名 | **不改** | 两方一致:docstring 已写明只处理已加载 session,改名无收益且不改变「先打开再恢复」的顺序 |

两处值得记下的自我修正:**sol 承认漏了 `replay`**、撤回了关于 Python 类型契约的过强论断;**grok 承认 `server.recover` 不该改名**。

### `replay` 落地后的连带修正

Rust 实现报告了一个真实分歧:它把「已进入 `execute` 后被取消」的 `safe` 调用记成 `not-executed`,而 Python/TS 记 `failed`/结果未知并保留材料。根因是根 spec 的措辞太松。已收紧为:**`not-executed` 只表示从未进入 `execute`;一旦进入,两档在任何终止原因下形状相同**。Rust 停止路径据此单独修正。

## 三语最终门禁(HEAD 4793790,顺序运行)

| 语言 | 结果 |
| --- | --- |
| Python | **1578 passed / 1787 subtests / 0 failed** |
| TypeScript | **0 failed** |
| Rust | **115 个测试目标 / 0 FAILED / exit 0** |

顺序运行(而非并行)是为了避开已确认的负载抖动:同一 deadline 用例在并发构建下误报过两次,单独跑 0.14s 通过。**该用例仍是待修项**——它把亚秒级真实时间当作判据,失败时会与真回归混淆。

## 多维度审查发现(2026-11-13,五路 grok)

### 高:公开历史与模型上下文绕过原 sources 闭包

工具从当前注册表消失后(MCP 刷新),`messages()` 与下一轮模型上下文用**当前注册表**查来源,得到空数组,宿主"按来源拒绝"的策略不被问询,已撤权工具的回执正文与 assistant `toolCalls` 仍被交付。

- TypeScript:`session/history.ts:317` + `session/session.ts:750-758`
- Python:`session/history.py:176-177` + `session/session.py:793-797`
- Rust:`session/history.rs:212-216` + `session/handle.rs:1345-1349`(`unwrap_or_default()`)

对照:`tool_facts`/`read_tool_value`/`find_input`/`response`/watch 的 message 与 delta 都走 `FactRead`,读日志 `session.toolSources`——同一主体在事实接口被拒,在 `messages()` 仍可见。

**修复方向**:历史交付前对每个原 call 用其**冻结来源**(call 上的 `sources`,否则日志 `toolSources`)做当前 read;名字已不在注册表时不得退化为空集。

### 中:TS/Python 两条 MCP 公开错误仍回显启动命令

| 路径 | TS | Python | Rust |
| --- | --- | --- | --- |
| 装配时来源未连接 | `server/agentServer.ts:236-239` | `server/agent_server.py:172-174` | 已用 `name_prefix` |
| 已连接工具无名字 | `definitions/mcpTool.ts:195-198` | `definitions/mcp_tool.py:201-203` | 已用 `name_prefix` |

反例:`command: ['/opt/secret/bin','--token','s3cret']` + `namePrefix: 'safe_'` → `details.toolSource` 为完整命令串。

### 三语一致性发现(路 C)

| # | 差异 | Python | TypeScript | Rust | 参照 |
| --- | --- | --- | --- | --- | --- |
| C1 | `safe` 进入 execute 后取消 | `not-executed/cancelled`（且调用已发生） | `failed/result-unknown` | `failed/cancelled` 带材料 | Rust |
| C2 | `safe` 进入 execute 后崩溃 | 无记录→`not-executed` | 无标记→`not-executed` | 盘上 `running`→结果未知 | Rust |
| C3 | MCP 未连接/无名字工具 | `toolSource`=启动命令 | 同 Python | `name_prefix` | Rust |
| C4 | 工具回执消息字段 | 有 `callId`,无 `createdAt`/`requestId` | 反之 | 同 Python | Python/Rust |
| C5 | `delegation-generation-limit`/`target-finished` 状态 | 409 | 400 | 409 | Python/Rust |
| C6 | `wait-deadlock` 状态与登记时机 | 400,先判定不登记 | 409,先 `admitCall` 再判定 | 400,先判定 | Python/Rust |
| C7 | 协调失败透传集合 | 含 `invalid-json`,不含 `cancelled` | 含 `cancelled`,含 `invalid-json` | 仅 6 项 | 无单一参照 |

### 测试有效性发现(路 D)

**核心结论**:若干"回归锁"锁的是旧契约或错误形状,变异验证可证。

- **D1** Python `test_tool_replay_tier.py:167` 快照切在 `execute` 入口之前(`:96-100`);给 safe 加 execute 入口标记时它**仍绿**。
- **D2** TS `ts-plain-batch-crash.test.ts:184-199` 锁旧契约;让 safe 也在 execute 前登记时它**变红**。
- **D3** MCP 未连接路径测试(`test_mcp_tools.py:323-334`、`mcp-tools.test.ts:370-378`)只比两项不查键集;改成 `name_prefix` 会让它们**变红**——即测试锁的是违规形状。
- **D4** `public-surface.test.ts:126-134` 断言运行时 `'appendBusiness' in session === true`,即类型收紧后**运行时仍可达**;测试锁的是类型层。
- **D5** 亚秒墙钟用例 4 处(`test_parallel_tools.py:702-720` 80ms、`test_workflow_invocation.py:246-275` 20ms、`test_cancel.py:95-109` 20ms、`rust/tests/parallel_tools.rs:1304` 300ms);同文件 `:723` 已有 `FakeClock` 的正确写法。
- **D6** 手写 journal 非当前写入路径:`recovery.test.ts:29-73`、`test_s2.py:304-405` 缺 `owner`/`contentVersion`/`toolSources`/binding,真实初始化回归不会打红。

### 公开 API 发现(路 E)

- **E1** Rust 无法在服务运行时关闭单个 session(`Session::close` 为 `pub(crate)`),Python/TS 都有 `session.close()`。
- **E2** Python `Session` 构造仍暴露 `channel`/`provider`/`protocol`/`authorize`/`tools`/`conversation` 等无下划线属性;`conversation` 是主会话记录,读它**不过 `messages()` 的授权**。
- **E3** Python 多一个 `Submission.join(timeout)`,另两语为 `pub(crate)`。
- **E4** TS 缺 `ProviderProtocol`/`Authorize`/`AgentServerOptions` 三个一等类型名;`exports` 仅 `"."`,无法子路径导入。

五路共 19 条已交 sol 裁决(含"哪几条是过度推断")。

## sol 对五路 19 条的裁决(2026-11-13)

**成立为缺陷**:#1 safe 进入 execute 后仍 not-executed(高)、#2 TS safe 执行中崩溃零事实(高)、#3 Rust 停止后仍执行(**阻断**)、#4 TS observe 先登记后检测环(高)、#7 历史绕过原 sources 闭包(高)、#8 两条 MCP 错误回显命令(高)、#10 工具回执字段集不一致(中)、#11 Rust 缺单 session 关闭(中)、#12 Python `Submission.join` 泄漏内部驱动等待(低,**收回为 `_join`**)、#15/#16 测试固化错误契约(中)。

**需收窄描述**:#5 内部 status 确有差异,但正常委派会转成普通工具回执,status 不落公开面,不能声称已出现 HTTP 差异;#14 入口前切点本身正确,缺的是"进入后崩溃"用例,不能据此说测试错了;#18 Rust 那条是测试看门狗不是业务期限;#19 TS 同文件 `:48` 已有真实创建测试,不能扩大为"恢复测试都不覆盖真实生产路径"。

**误报/非缺陷**:
- **#9 是事实错误**:`conversation` 记录只有 `conversationId/messageCount/key`,**不含历史正文**——"读它就绕过正文授权"不成立。仍是公共面整理问题(低)。
- **#6 误报**:三语取消机制本就不同(Python 用 `asyncio.CancelledError`、Rust 用 `Outcome::Stopped`、TS 用 `ServiceError('cancelled')`),不能机械同步字符串集合;未找到 R 侧能触发所称 `invalid-json` 的路径。
- **#13/#17 是设计选择**:类型名字缺失不妨碍结构类型装配;合同要求的是"内部成员不成为**支持的**公共 API",不要求运行时绝对不可达。

**sol 补充的一条硬约束**:「持久写入派发事实」与「宿主处理器第一条指令」**无法原子**,必须显式定义一个统一的线性化点并测试;不能同时声称"函数没跑就必定 not-executed"和"跑过就必有持久事实"。

**后续顺序**(排除在途 #1–#3、#7):#8(连同 #16 测试)→ #4 → #11 → #10;#14/#15 并入 #1/#2 的验收,不单列。

## 审查驱动的修复与最终门禁(2026-11-13)

**已修并提交**(每项均先红后绿):
- Python `0a5be02`:safe 在进入 `execute` 时写派发事实;历史改用冻结来源解析(与 `fact_read` 同源)。
- TypeScript `d8b2bd1`:同上。
- Rust `e1505ac`:`open_running` 返回 `bool`,停止批已闭合时**拒绝执行**(多线程会合点证明修前 execute 1 次、修后 0 次);历史改用 `records/read_sources.rs::frozen_sources`。

**最终门禁(顺序运行)**:

| 套件 | 结果 |
| --- | --- |
| Python | **1581 passed / 1787 subtests / 0 failed** |
| TypeScript | **2421 passed / 0 failed** |
| Rust 默认 | **116 个目标 / 0 failed** |
| Rust `--features mcp` | **116 个目标 / 1388 passed / 0 failed** |

**未修、已裁决待排期**(sol 建议顺序 #8 → #4 → #11 → #10):
- #8 TS/Python 两条 MCP 公开错误仍回显启动命令(含 #16 测试需改为完整等值+多哨兵)
- #4 TS `conversation_observe` 先登记后检测环,崩溃可能把应拒绝的等待恢复为真实等待
- #11 Rust 缺单 session 关闭(`Session::close` 仍 `pub(crate)`)
- #10 工具回执消息字段集三语不一致(`callId` vs `createdAt`/`requestId`)
- #12 Python `Submission.join` 应收回为 `_join`

**已裁决为不修**:#6(透传集合差异,取消机制本就不同)、#9(conversation 不含正文,非授权绕过)、#13/#17(类型名缺失与运行时可达,均非缺陷)。

## 裁决后修复完成(2026-11-13)

sol 排定的 #8 → #4 → #11 → #10，加 #12，全部落地并可验证：

| 项 | 提交 | 关键证据 |
| --- | --- | --- |
| #8 Python/TS 两条 MCP 公开错误回显命令 | `b9aa4e1` / `ec7e307` | 两条路径 `details` 恰为 `{toolSource: namePrefix, reason}`；各用三个不同哨兵（command 参数 / env 值 / 异常文本）断言不出现在公开 details |
| #4 TS observe 先登记后检测环 | `5d39dcd` | 红：成环调用在 journal 里留 1 条 `running`；绿：0 条。恢复路径重新检测环，已接纳的环被拒绝而不是恢复成真实等待 |
| #11 Rust 缺单 session 关闭 | `864408d` | `Session::close` 公开；关 A 后 B 仍可完成；与 `AgentServer::close()` 并发无 panic；活跃 watch 以 `session-closed` 结束 |
| #10 工具回执公开字段集 | `75ce989` | 键集恰为 `{index, role, content, turnId, callRef, callId, name, isError}`；`callId` 取自同快照 assistant `toolCalls` 的 `id`；缺声明则 `corrupt-session` |
| #12 Python `Submission.join` 收回 | `dac1823` | `_join` 保留实现，`when_idle` 的真实内部调用点一并改；公开 `Submission` 只剩 `wait`/`request_id` |

**门禁**：

| 套件 | 结果 |
| --- | --- |
| Python | **1582 passed / 1787 subtests / 0 failed** |
| TypeScript | **2426 passed / 0 failed** |
| Rust 默认 | **117 目标 / 0 failed** |
| Rust `--features mcp` | **117 目标 / 1392 passed / 0 failed** |

**本轮新定的一条合同**（sol 指出必须显式）：「派发的线性化点」= 持久化的派发事实本身，先提交事实再调宿主；「事实已提交、宿主未执行」的窗口按已派发/结果未知记录（保守方向）。三语已一致，见 `tool-conversations` spec。

**仍然未做**（不属于已裁决的缺陷）：`implementation.compatible` 只比声明摘要（待取证后决定）；持久来源标识 `mcp:<command>:<tool>` 含命令（属身份非诊断）；4 处亚秒墙钟测试；`repair-sdk-ownership-boundaries` 的 5 项从未对当前代码验证过的检查；`demote-http-delivery` 的文档同步与归档。

## sol 阶段终审：需返工(2026-11-13)

六个提交中 `b9aa4e1`/`ec7e307`/`75ce989`/`dac1823` 与两笔合同变更通过；`5d39dcd` 与 `864408d` 需返工，另有一条我漏判的三语分歧:

**R1（`864408d`）Rust 并发关闭越过未完成的 child 清理**
`join_tasks` 用 `child.task.take()` 领取句柄,第二位关闭者见空集合即返回。审查用独立消费 crate 复现:第一次 `session.close()` 在 child 清理阶段 pending 时,`AgentServer::close()` 约 4ms 返回,**新的 `AgentServer` 已能取得同一卷所有权**。卷锁仍在 server,未证明数据破坏;要修的是「第二个关闭者提前认定清理完成」。

**R2（`5d39dcd`）observe 两处误拒绝**
- 恢复路径在检查可读消息/wait-any 满足**之前**就判环:已接纳的环即使 caller 有 pending 消息也被写成 `wait-deadlock`,而现场入口会返回 `reason:"message"`。恢复与现场必须同序。
- `waitGraph.ts:133` 逐个保留 working target 的边,没有在 wait-any 目标已终结时解除整个等待:A 等 B/C、C 已完成、B 等 A 时仍判死锁,而 A 已满足唤醒条件——**陈旧边**。
- 边界:解除条件**已提交成立**时不得用陈旧边拒绝;真正成环且解除条件未成立时仍要拒绝。

**R3（新发现,我此前误判为"三语已一致"）TS 混合批后项分类**
`batch.ts:751` 把**当前执行项**的 `replay` 传给 `declareUnrecorded`,给未登记的兄弟项选占位形状。于是 unsafe 前项让**从未执行的 safe 后项**失去 `dispatchStarted:false`,恢复后 TS 读 `unknown`、Python 读 `not-executed`。合同已更正(`6cad747`):未轮到的 safe 后项必须保持 `not-executed`。

**sol 认可的部分**:线性化点选择正确且三语一致(先写事实再调宿主);`callId` 来源合格(同快照已提交身份,非猜值);去掉 `requestId` 有替代溯源路径;但去掉 `createdAt` **确有**逐回执墙钟时间的损失,不能声称"完全没有溯源损失"。

**sol 建议的下一步**:`repair-sdk-ownership-boundaries` 的加载/关闭所有权行为验收,并把本次并发 close 反例作为第一条。

### 两路终审的分歧与采信

**grok 判「六笔全部通过」**，并给出 6 个变异验证（全部能把对应断言打红）：

| 变异 | 结果 |
| --- | --- |
| `toolSource` 改回命令拼接 | `test_mcp_tools.py:342` 红，实际 `'/opt/secret/bin --token CMD-LEAK-7f31'` |
| `admitCall` 挪到环检测之前 | `:210` 红，`admitted.length` 为 1 |
| `callId` 退回 `callRef` | `:135` 红，实际是 UUID |
| 先按游标截断再投影 | `:152` 红，`corrupt-session`——证明 `callId` 依赖整段快照 |
| `resumeWait` 把 `cycle` 固定为 null | `:294` 超时，状态停在 `running` |
| 加回公开 `join` | `test_public_surface.py:78` 红 |

它还确认三语线性化点一致（Python `batch.py:287-289`、TS `batch.ts:751-756`、Rust `batch.rs:604-617` 都是先事实后宿主），并指出两处**既有**差异（非本轮引入）：TS 串行 `unsafe` 到 `flush` 才落盘（Python/Rust 在授权前）；`replaceCycleDecision` 是进程级测试缝，忘了装回会让本进程后续等待不再判环。

**但 grok 漏掉了 sol 的两条**：Rust 并发关闭越过未完成的 child 清理（竞态，静态读不出）、TS 混合批后项分类（需真实探针）。**以 sol 的可复现证据为准**——两条都已转返工任务（R1/R3），R2 是 `5d39dcd` 自身的解除条件缺口。

教训：静态审查 + 变异验证能证明「测试锁住了实现」，但证明不了「实现满足合同」；并发与跨语言分类仍要靠可控探针。

### R3 修复后暴露的新分歧（待裁决，未擅自扩大）

TS 修好 safe 后项后（`unknown` → `not-executed`），实现者指出：**未轮到的 `unsafe` 后项**两语仍不同。

- Python：`open_dispatch` 只给正在派发的那一次落事实，后项在轮到自己前没有记录 → 恢复收成 `not-executed`。
- TypeScript：声明与派发标记同批提交，每个已声明调用都必须有一条记录 → 给未轮到的 `unsafe` 兄弟写无标记的 `running` → 公开读 `unknown`。
- 规范目前只写了「尚未轮到的 **safe** 后项」必须 `not-executed`，未覆盖 unsafe 后项。

实现者选择不跟 Python（改成 `not-executed` 会改变既有「全 unsafe 批崩溃」形状，而那可能与并行组语义相关）。**待下一轮 sol 裁决**：未轮到的 unsafe 后项应该是 `not-executed`（它确实没跨过自己的线性化点）还是 `unknown`（保守，且与并行组占位一致）。若定为 `not-executed`，需同时决定全 unsafe 批的崩溃形状是否随之改变。

### 返工完成(2026-11-13)

| 项 | 提交 | 修复方式 | 红→绿证据 |
| --- | --- | --- | --- |
| R1 Rust 并发关闭越过未完成清理 | `2c668da` | `Session` 持有 `ChildCleanup` future;首次 `join_tasks` 把任务收进它,后续关闭者轮询同一个 future;drop 不丢句柄(挂在 session 上,不 spawn) | 修前第二个关闭者在 child 回调仍挂起时返回 `["session-again"]`;修后两个关闭都晚于 `child-returned`。drop 首个 close 后,后续 close 同样等满 |
| R2 TS observe 两处误拒绝 | `e943f0f` | 抽出共用的 `releasedWait`(可投递消息→`message`,无目标或任一 wait-any 目标已不 working→`completed`,否则 null);现场入口、`awaitTargets`、`resumeWait` 都先看解除条件再判环;`waitEdges` 在解除条件成立时不再贡献任何边(含仍 working 的其余目标) | 修前 5 通过 2 失败(恢复后是 `failed` 而非 `succeeded`;`deadlockTarget` 仍返回 A);修后 7 项全过。真环仍拒绝 |
| R3 TS 混合批后项分类 | `7efb03e` | `declareUnrecorded` 按**每个兄弟自己的** `replay` 决定占位,不再借用当前执行项 | 修前第 2 项公开状态 `unknown`;修后 `not-executed`,`execute` 计数 0、无 prepared/sources |

顺带修掉噪声源:`955777f` 把 3 个亚秒墙钟期限用例改为「先等进入屏障,再由注入时钟推进」,断言数量未放宽;负载下(同时跑 Rust 474 项)5 连跑全过。

**门禁**:Python **1582** / TypeScript **2433** / Rust 默认 **117 目标 / 1382 passed** / 0 failed。

**仍待裁决**:未轮到的 `unsafe` 后项 Python 读 `not-executed`、TS 读 `unknown`(规范只覆盖了 safe 后项)。

mcp 套件补记:Rust `--features mcp` **117 目标 / 1394 passed / 0 failed**。

## 合同 runner 的实际状态(2026-11-13,直接取证)

`scripts/` 下 16 个 `check-*-contract.py` 里,**只有 `check-http-contract.py` 还能跑**,其余 14 个引用的 fixture 程序在重写与归档后已不存在:

| runner | 引用的缺失路径 |
| --- | --- |
| `check-timeline-contract.py`(被 9 个 runner 作为基座) | `python/scripts/timeline-contract-server.py`、`typescript/dist/test/timeline-contract-server.js`、`rust/target/debug/examples/timeline_contract_server` |
| `check-configuration-contract.py`、`check-delegation-contract.py`、`check-model-usage-contract.py`、`check-workflow-contract.py` | 各自的 `python/scripts/*-runner.py` 与 TS/Rust 对应二进制 |

直接证据:`python3 scripts/check-timeline-contract.py python` 在启动阶段就以 `AssertionError: timeline fixture exited` 失败;`python/scripts/` 目录本身已不存在,相关源码只在 `archive/python_old/scripts/` 与 `archive/rust_old/examples/` 里。

**影响**:`docs/implementation-matrix.md` 有多处以这些 runner 作当前证据链接(如 R02 行的「三语言HTTP/SSE」指向 `check-large-response-contract.py`)。这些是**当时**的运行记录,现在不可复现。这正是本 change 批次 3 第 1 项(「8 个 HTTP 相关 runner 改挂参考实现或标注参考契约」)的实际体量——不是改标注,是这些 runner 已经失效。

**待裁决**:整体退役 vs. 逐个移植到当前 SDK。判据是这些 runner 覆盖的跨语言一致性是否已被三语原生套件覆盖;若没有,退役会丢掉「三语同形」的唯一自动化证据。

## sol 复验(2026-11-13):R1/R3 通过,R2 不通过

**R1 通过。** `ChildCleanup::poll` 持锁轮询同一个 future,只有 `Ready` 才转 `Done`;第二个关闭者等锁后轮询同一 future,不会误见 `Done`。独立分发消费探针验证:并发等待、drop 首个 close 后续接、完成后重复关闭、session 与 server 所有权区别,全部符合。
- **精确表述**:「完整清理」= 同一次**有界**清理过程完成(含超界放弃),不等于所有同步宿主回调必定退出。
- **残余**:若全部 close future 都被 drop 且 session 仍存活、无人再 close,清理停在 `Pending`。在「close 必须被 await、取消后允许后续 close 接续」的语义下可接受——保证的是**不丢失清理所有权**,不是取消后仍后台完成关闭。

**R3 通过原报告场景**(unsafe 前项挂起 + 冷恢复后,safe 后项为 `not-executed`,执行次数 0)。

**R2 不通过 —— 新反例:可撤销解除被用来删边。**
`releasedWait` 把「caller 有可读 pending 消息」也当解除条件,`waitEdges` 据此删除整组边。但该条件依赖**当前授权**,可撤销。反例:A 等 B、A 有来源不可读的 pending 消息;B 申请等 A 时图遍历恰好问得「可读」→ 省略 A→B → 接纳 B→A;之后权限变拒绝,A 继续等 B,两者都 `running`、两个 waiter、无 deadline、无内部退出路径。
**判据**:单调解除(终态/wait-any 满足,不可撤销)可以删边;可撤销解除只能决定「此刻能否返回」,SHALL NOT 参与边构造。

## 新裁决:未轮到兄弟按批级规则分类(非 replay 档位)

`replay` 描述**重复派发的安全性**,不能代替**这一次调用的派发证据**。已由 `d72beae` 落进 `tool-conversations` spec:

> 同一模型声明批中每个调用独立区分声明事实与派发事实,该区分 SHALL NOT 由 `replay` 决定;声明/配对占位/额度预留本身不构成派发;未跨过自身线性化点的调用(含串行未轮到兄弟与尚未开始的后续组)均为 `not-executed`;并行组的一次派发提交同时构成其覆盖成员的线性化点。

三类形状:

| 崩溃位置 | 正确形状 |
| --- | --- |
| 串行全 unsafe 批,第一项派发后挂起 | 第一项 `unknown`;未轮到后项**全部 `not-executed`** |
| 并行组准派发成员已同批提交派发事实 | 该提交覆盖的成员均已跨过线性化点;无结果者 `unknown` |
| 后续组只有声明 | 全部 `not-executed` |

**TS 的旧「全 unsafe 批未轮到兄弟读作 unknown」形状本身不正确**,0.1.0 无兼容理由保留。Python/Rust 因未轮到兄弟没有记录,恢复时自然读作 `not-executed`,已符合。

### grok 独立复验(同轮,detached 快照 A/B)

用独立 crate / 独立 test 对 `e943f0f`(旧) 与修复提交(新) 各跑一遍探针:

| 项 | 旧提交 | 新提交 |
| --- | --- | --- |
| R1 并发关闭 | 失败:事件只有 `["session"]`,第一次 close 在回调仍挂着时返回 | 通过:三个关闭者都排在 `child-returned` 之后,期间卷锁仍被占 |
| R1 drop 首个 close 后再 close | 失败:后一次立即返回 | 通过:25ms 内不返回,放开回调后才返回 |
| R2 恢复 + 已有可读邮件 | 失败:收成 `failed` | 通过:收成 `succeeded`,`reason:"message"`,账上无 `wait-deadlock` |
| R2 wait-any 目标已终结 | 失败:`deadlockTarget` 仍返回 A | 通过:返回 `null`,提交可完成 |
| R3 unsafe 在前 + 两个 safe | 失败:safe 后项 `dispatchStarted` 是 `undefined` | 通过:两条 `dispatchStarted:false`、冷开与 `recover()` 后均 `not-executed` |
| R3 safe 在前 + 两个 unsafe | 失败:未执行的 unsafe 借到 `dispatchStarted:false` | 通过:`7efb03e` 后 unsafe 后项保持未标记 `running` → `unknown` |

拒绝能力未被改没:解除条件不成立的真环,活路径与崩溃前缀恢复都仍是 `wait-deadlock`。

**两路复验的交集与差集**:grok 的 R2 探针用的是**终态解除**(不可撤销),sol 的 R2 反例用的是**可读消息解除**(依赖当前授权、可撤销)——两者互补。grok 判「R2 通过」是在终态解除的范围内成立;sol 的反例仍有效,由 `01a1d322` 修。

**R1 已确认的残余**(两路一致):100ms 窗口一旦被首次 poll 武装,即使之后没有任何 close future 存活,该窗口仍会走完;之后再 close 不会等同步回调。调用方要么把 close future 留到结束,要么在窗口内再 close 一次。

## 第二轮修复完成(2026-11-13)

| 项 | 提交 | 修复方式 | 红证据 |
| --- | --- | --- | --- |
| 普通 stop 夹带完整工具调用(Python) | `bb7a1c5` | 协议层 `finish == "stop"` 且 `completed` 非空 → `invalid-stream` | **改动前 `execute` 计数为 1**:该帧确实派发了工具,输入还被判 `completed` |
| 同上(TypeScript) | `dc52eaf` | `protocol.ts` 同位置 | 改动前 `execute` 为 1、终态 `{status:'completed'}`,工具派发后还吃了下一帧的普通停止 |
| 同上(Rust) | `f795848` | `chat_completions.rs` 收集 `complete_calls` 后 | 改动前 `execute` 为 1 |
| 未轮到兄弟按批级规则分类(TS) | `482ece8` | `declareUnrecorded` 一律写 `dispatchStarted:false`;协调等待占位同样;`admitCall` 整段替换去掉 `false`;`admittedWait` 要求 `dispatchStarted !== false` | ①③ 改前第二/三项读 `unknown`;④ 并行组仍 `unknown`;⑤ 已接纳 observe 仍可续等 |
| 可撤销解除不得删边(TS) | `d17cad0` | `waitEdges` 的删边条件从 `releasedWait(...) !== null` 改为 `monotonicRelease(targets)`;可读消息只决定「此刻能否返回」 | 探针改前 `{bothObserveStillRunning:true, waiters:2, deadline:null}`、`reads:[false,true,false,false]`;改后 B 的 observe 为 `failed`/`wait-deadlock`(409,`constraint:"wait-cycle"`) |

三语 `invalid-stream` 守卫都落在**协议适配层**,结果类型此后不可能同时携带普通停止与工具调用;下游没有再加重守卫(不可达)。

**门禁**:Python **1586** / TypeScript **2445** / Rust 默认 **118 目标 / 1386 passed** / 0 failed。

mcp 套件:Rust `--features mcp` **118 目标 / 1398 passed / 0 failed**。

## sol 第二轮终审:两项阻断(2026-11-13)

**已关闭**:原 R2 反例(五步重跑,`waitEdges` 不再调用 `releasedWait`);`admitCall` 整段替换未造出半接纳状态(拒写探针:原 `false` 占位完整保留,随后合法接纳成功);`invalid-stream` 三语守卫位置正确,所列边界帧无绕过。

**阻断 A — 冷开公开事实缺项。**
Python/Rust 普通串行批可以只有 assistant 声明而没有未轮到兄弟的 call 记录;公开工具事实页只遍历已有 call,不从声明补出未执行项,于是那些兄弟**直接缺席**。TypeScript 有 `dispatchStarted:false` 占位,所以返回 `not-executed`。

| 排列 | TS 冷开 | Python/Rust 冷开 | 恢复后 |
| --- | --- | --- | --- |
| 全 unsafe 串行 | 前项 `unknown`、后项 `not-executed` | 前项 `unknown`、后项**缺席** | 同形 |
| 全 safe 串行 | 同上 | 同上 | 同形 |
| 混合串行(两序) | 同上,与 replay 无关 | 后项缺席 | 同形 |
| 显式并行组 | 已提交组成员 `unknown`、后组 `not-executed` | 相同 | 同形 |

违反 `tool-conversations:388`「**冷开读取**与显式恢复收尾均为 `not-executed`」——缺席与返回一条 `not-executed` 是不同的公开形状。

**阻断 B — Python/Rust 仍用陈旧 wait-any 边。**
A 已接纳 wait-any(B, C),C 终态已提交,A 尚未写完成回执,B 申请等待 A:Python `wait_graph.py:103`、Rust `wait_graph.rs:241` 逐目标保留仍 working 的边,留下 A→B,误拒 B→A。TS 已整组删边。违反 `conversation-delegation:158`。

**sol 认可的取舍**:严格协议守卫会拒绝终止声明不一致的兼容 provider(Ollama #16212 这类);0.1.0 范围内可接受。

## 源码外分发消费验收(2026-11-13)

| 语言 | 包 | 字节 | HTTP 交付层 |
| --- | --- | --- | --- |
| Python `09b7ba1` | `solaris_agent-0.1.0-py3-none-any.whl` | 339,627 | 无(`unzip -l` 无 `http_server`/`examples/`/`py.typed`) |
| TypeScript `c6c0cdb` | `solaris-agent-0.1.0.tgz` | 2,373,157 | 只有 `examples/http-server.ts` 与 `dist/examples/`,文件头写明是参考交付层;`exports` 只有 `"."` |
| Rust `c6c0cdb` | `solaris-agent-0.1.0.crate` | 1,473,002 | 无(`cargo package` 打印 `ignoring example http_server`,`include` 不含 `examples/`) |

消费程序只 import 公开入口,在仓库之外安装与运行:

| 行为 | Python | TypeScript | Rust |
| --- | --- | --- | --- |
| stop 夹带完整工具调用 | 通过 | 通过 | 通过 |
| 未轮到的兄弟 | 通过 | 通过 | 通过(见下)* |
| 历史来源闭包 | 间接验证 | 间接验证 | 间接验证 |
| MCP 未连接错误 | 通过 | 通过 | 通过 |
| 工具回执 8 字段 | 通过 | 通过 | 通过 |
| 单 session 关闭 | 通过 | 通过 | 通过 |

\* Rust crate 打自 `c6c0cdb`,**未包含** `dadc088`(冷开补未派发事实),所以冷开时只列出已进入的 `head`,后两项要等 `recover()`。这是打包时点造成的,不是缺陷;最终 HEAD 需重打复验。

**只在包外暴露的三点**:
1. **Python 默认 provider 缺依赖时报 `internal-error`**——`python/pyproject.toml` 的 `dependencies = []`,而 `llm/chat_completions.py:438` 惰性 `import aiohttp`。宿主不额外安装时,真实 SSE 一律打成 `internal-error`、SSE 命中数 0,没有任何「缺 aiohttp」的提示。对照 MCP 的既有做法(`unsupported-capability` + `install` 提示),这里应给同样可诊断的失败。
2. **wheel 无 `py.typed`**——运行时不受影响,类型检查器不把该包当作有类型信息。已裁决推迟,不改。
3. **主 conversationId 形态不一致**——Python/Rust 是 UUID(须从公开 `activity()` 取,传 `"main"` 得 `investigation-forbidden`/403),TypeScript 是字符串 `"main"`。无共同合同钉死该形态,但宿主跨语言改写时要多一步。待裁决。

**同形性正面证据**:三语公开 `tool_facts` 在 `recover()` 之后形状一致(`head=unknown/result-unknown`,`peek`/`tail` 为 `not-executed/result-unknown`,execute 计数 0);工具回执键集恰为八项且 `callId` 等于同页 assistant `toolCalls[].id`;MCP 未连接 `details` 恰为 `{toolSource:"safe_", reason:"mcp-source-not-connected"}`,命令/环境哨兵均不出现。

## grok 第二轮终审:两项发现(2026-11-13)

**A. `monotonicRelease` 不是单调的(性质被证伪)。**
活会话探针:关闭 child C 之前边在 → `closeChild(C, completed)` 之后边消失 → 再经会话 `commit` 把 C 写回 `working`,边**立刻回来**。另有 `mainStatus`:`interactive.active !== null` 时主会话会重新变成 `working`。
即「终态不会回来」只对**写入端**成立,图每次现读 `status !== "working"`,不记住「已经放过」。
**但未能构造出线上死锁**:释放条件成立与 A 写完成回执在同一轮里完成,窗口在实践上不存在。所以这是**不变量被证伪**,不是已复现的环。
**正确做法**:把「删边」的条件从「此刻目标不在 working」收紧为「该等待已提交完成回执」——边只随等待自身结束而消失,天然单调;或在同一串行段内完成「判定 + 写回执」并把这个前提写进 README 与测试。

**B. stop 守卫会误伤真实 provider(合同与现实的冲突)。**
grok 给出公开证据:vLLM PR 25054 的具名 `tool_choice` 流式响应最后一帧是 `finish_reason=stop`;`llm_chatgpt` 0.6.0 变更说明记录 OpenAI 会**间歇性**、兼容服务会**稳定地**用 `stop` 结束一个完整工具调用。这些是**合法工具轮次**,不是畸形帧。
即签收该守卫 = 接受 vLLM 具名工具流、间歇性 OpenAI 与同类兼容服务的工具轮次变成**不可重试的 `invalid-stream`**。
说明:严格拒绝并非本轮发明——`workflow-channel/spec` 原本就有「正常停止标记夹带工具调用 → 按无效结果拒绝,不派发工具」。本轮把它提升为协议级规则。冲突在合同本身:合同按协议本意写,现实按兼容惯例发。

**grok 同时确认**:三语在 `stop`+完整调用、`null` 后 `stop`、`finish_reason:"tool_calls"`、legacy `function_call`+`stop`、空 id、双 `finish_reason`、只有 `null` 等全部边界帧上**同码且零派发**;`admitCall` 没有第三种公开状态(TS 用缺省键、Python/Rust 把 `false` 翻成 `true`,公开读都是 `running`,冷读都是 `unknown`,恢复都续等);批级四排列三语同形。

## sol 裁决两项(2026-11-13,`acdf42e` 落合同)

**Q1 选 B:归一化为工具轮次。** sol 撤回上一轮「无法确认存在合法 provider」的论证——vLLM PR #25054 已合并,明确把具名工具的流式结束理由改为 `stop`;`llm_chatgpt` 记录 OpenAI 间歇性、兼容服务稳定地用 `stop` 结束完整工具调用。继续严格拒绝会把真实工具轮次变成不可重试失败,0.1.0 可改合同,代价不值得保留。
- 归一化必须**在协议适配层**完成,使结果对象从不携带「普通停止 + 工具调用」;不是删守卫后留下矛盾结果。
- 既有结构校验(id/name 为空、重复 id、参数非法)保留 → 仍 `invalid-stream`。
- sol 明确承认代价:归一化会接纳「结构完整但 provider 错误输出或并非模型本意」的调用;**不能宣称零风险等价**。`finish_reason=tool_calls` 同样不能证明模型内在意图。安全目标落为「副作用必须有接纳后的结构化调用,并通过原参数、授权、停止、期限与持久派发门槛」。

**Q2 选 (a):边绑到等待自身的结束事实。**
- 删边条件从「目标此刻不在 working」改为「该等待的配对收尾事实已持久提交」。目标状态与消息可读性都只表示**可以完成**,不表示**已经结束**。
- 接纳新阻塞等待时,在**同一串行接纳段内先结算**已满足返回条件的既有等待(提交其配对回执),再按最新提交事实构图;不得先省略边再异步补回执。
- sol 不接受「同一轮里完成」作为替代——TS 的 `resumeWait` 明确让 `completed` 分支经过 `await` 后才补回执,不能据此声称「判定与写回执必在同一串行段」。
- 登记为**不变量缺口**,不是已复现的线上死锁。

### Q1 归一化落地(2026-11-13)

| 语言 | 提交 | 归一化后 |
| --- | --- | --- |
| Python | `8960915` | `execute` 1、`stop == "tools"`、终态 completed；改动前是 `invalid-stream`/计数 0 |
| TypeScript | `358cac8` | 同上；全量 2450 / 0 |
| Rust | `0571acd` | 同上；测试文件改名 `normalize_stop_tool_calls.rs`；两套 1397 / 1409、0 failed |

**三语一致保留结构拒绝**：id/name 为空、重复 id、参数增量非字符串 → 不可重试 `invalid-stream`、零派发。
**一处刻意不统一在协议层**：参数文本不是合法 JSON 时，三语都与 `tool_calls` 路径一致——先成为工具轮次，再由工具层记 `not-executed`/`invalid-arguments`、零派发。在协议层改成 `invalid-stream` 会连带改变 `tool_calls` 路径，超出本项。

### Python 缺依赖可诊断(包外暴露)

`322bd41`：缺 `aiohttp` 时抛 `unsupported-capability`，`details` 为固定常量 `{"capability":"chat-completions","install":"pip install \"solaris-agent[aiohttp]\""}`；`pyproject.toml` 新增可选组 `aiohttp = ["aiohttp>=3.9"]`，`dependencies` 仍为空。
**持久化闸门的放宽方式**:`public_diagnostics` 对 `_CHAT_COMPLETIONS_DEPENDENCY` 做**常量精确匹配**,不是形状匹配——上游无法用 `{capability, install}` 注入任意文本。改动前同一场景是 `internal-error`。

### Q2 等待边绑定结束事实:三语落地(2026-11-13)

| 语言 | 提交 | 结算落点 | ① 回执先于接纳的证据 |
| --- | --- | --- | --- |
| Python | `7ecd4ad` | `observe.run` 的 `_settle_ready`,在新等待自己的即时返回之后、`deadlock_target` 之前 | C 的 `close` 被挡住不唤醒 A,故 A 的驱动不可能自己写回执;探针在 `deadlock_target` 入口读到 A 已 `succeeded`,随后 B 被接纳 |
| TypeScript | `f5f241a` | `runObserve` 的 `settleReleasedWaits`,在 `releasedWait` 之后、`deadlockTarget`/`admitCall` 之前,无 `await` | 日志序号 `statusSeq(callId, succeeded) < statusSeq(call:probe, running)` |
| Rust | `b993402` | `observe::run` 的 `settle_ready_waits`,在新等待自己不能返回之后、`deadlock_target` 之前,无 `await` | A 的 `succeeded` 记录与 `reason:"completed"` 回执在同一日志批,其 seq 严格早于 B 第一次被接纳为真实 `running` 的 seq |

三语一致:**提交被拒/授权不明/停止/期限/找不到所属输入时,被结算的等待保持 `running`,边继续留着**——不靠"省略边"蒙混(③ 用例锁死)。`wait-deadlock` 的 code / status / details 形状未变。

**门禁**:Python **1600** / TypeScript **2451** / Rust 默认 **120 目标 1399** / mcp **1411**,全 0 failed。

### Q1 归一化的下游影响(自查)

`stop` 字段被改成 `"tools"` 后,三语所有读它的位置:

| 位置 | 判断 | 归一化后是否仍正确 |
| --- | --- | --- |
| `surface/response.py:24` | `stop not in ("stop","tools","length")` → 无效 | 是(`tools` 在允许集内) |
| `execution/generation.py:60` | `stop == "length"` → `truncated-output` | 是 |
| `execution/generation.py:62` | `stop != "stop" or toolCalls` → `unexpected-tool-call` | 是(**无工具 channel** 收到归一化的 `tools` 应拒绝);`stop != "stop"` 这一半在归一化后恒与「有 `toolCalls`」同真,分支未失效 |
| TS `turn.ts:68`/`request.ts:21`/`message.ts:642`/`generation.ts:21` | 同上的 `stop !== 'stop' \|\| toolCalls` | 同上 |
| `model/attempt.py:291` | 直接记录 `stop` | 是(记录归一化后的值,与 wire 意图一致) |

结论:**没有下游因归一化而改变行为**;`unexpected-tool-call` 这条防护对无工具 channel 仍然必要且有效。

## sol 第三轮终审:三项阻断(2026-11-13)

**已确认通过**:Q1 归一化三语同形(合法参数);`stop` 字段的全部下游消费位置已逐条核对,**未发现因归一化而改变行为的路径**,workflow 的遗漏 end 纠正是先按 `toolCalls` 非空分流、不是按 `stop`;Q2 三条回执链**均无 `await`**;Q2「不再靠目标状态删边」三语均已做到,已结束的等待不会被恢复重建;包外缺陷的修法不过度——`public_diagnostics` 是**整体常量精确匹配**,上游无法注入任意文本,extra 名与 `install` 提示一致。

**阻断 A — 非法 JSON 参数的公开状态三语不同。**
`stop` + 结构完整但参数文本非法 JSON:三语协议层都不解析参数(正确),但工具层收尾不同——
- Python `core/tool/batch.py:294` → `_fail` → **`failed/invalid-arguments`**
- Rust `core/tool/batch.rs:526` → `fail → write_failure` → **`failed/invalid-arguments`**
- TypeScript → **`not-executed/invalid-arguments`**(专项测试 `test/stop-with-tool-calls.test.ts:177` 明确断言)

且 Python/Rust 的归一化专项测试**没覆盖**这个分支。

**阻断 B — Rust 的「结算—构图—判环—接纳」不在同一互斥边界内。**
`observe::run` 分别调用结算、`deadlock_target`、`open_running`,构图经多次独立状态读取,直到 `open_running` 才重新取提交锁。child 用 `tokio::spawn` 可在不同线程并发,于是可能:A 检查等 B 未见 B 的等待→判环通过;B 检查等 A 未见 A 的接纳→判环通过;A 提交 `running`;B 提交 `running`→**形成互等**。违反「同一 session 串行接纳」合同。本轮未做确定性竞态复现,但源码交错可成立。

**阻断 C — Python/Rust 代结算未复核原 observe 的当前 `execute` 授权。**
- TypeScript `observe.ts:122` 的 `settleOne` 重新调用原 observe 的 `toolDecision('execute')`,拒绝/未知时保留边。
- Python `observe.py:151` 的 `_finish_allowed` 只查输入、期限与 qualification,**未调 `dispatch.authorize`**;内存探针在授权固定拒绝时取得 `_finish_allowed=True`、授权回调调用次数 0。
- Rust `observe.rs:248` 的 `settle_one/can_finish` 同样未复核。

材料 read 检查不能替代 `execute` 检查。

### 三项阻断修复(2026-11-13)

| 阻断 | 提交 | 做法 | 红证据 |
| --- | --- | --- | --- |
| A 非法 JSON 参数三语不同 | `da8702b` + `ac50c22` | 合同钉死「已受理并尝试解释的调用参数失败 → `failed`/`invalid-arguments`」;TS 把 `prepare()` 失败从 `refuse` 改走 `failCall`;`refuse` 只留给从未尝试的调用 | TS 改前 `not-executed`/`invalid-arguments`,改后 `failed`/`invalid-arguments`;同时改了 4 个锁住旧形状的断言文件 |
| B Rust 接纳不原子 | `c1d9d0d` | `with_wait_admission`:按 `session_id` 的进程内 `Mutex<()>`(弱引用回收槽),同一临界区内「结算→`deadlock_target`→停止/期限复查→`open_running`」,无 `await` | 多线程 4 worker + `arm_open_running_gate` 让双方都停在状态锁前:改前 `arrivals=2`、两条 observe 都 `running`;**改后第二方得 `wait-deadlock`** |
| C Python/Rust 代结算未复核 execute | `82bada6` + `c1d9d0d` | 提交回执前按**原调用**的 `rawArguments` 与原工具名重问 `execute`;`Deny`/`Unknown` 保留边 | Python 改前 execute 复核次数 **0**、A 被结算;B 未被拒。改后首次复核即 `False`,A 保持 `running`,B 得 `wait-deadlock` |

`receipt.rs` 的测试闸门从单槽改成按 session 分槽,避免并发测试互相拆闸。

### grok 独立探针裁决(在 `c1d9d0d` 上):可签收

- **Q1 三语真实 SSE**:交互式 `stop`+完整调用 → execute 1、`stop=tools`、无 feedback;generation 同形状 → `unexpected-tool-call`、execute 0;workflow `stop`+调用→纯文本→`end` → execute 1、feedback 1(与「纯文本→end」同)。
- **Q1 边界三语一致**:参数 JSON 非法 → `failed`/`invalid-arguments`;schema 不匹配 → 同;工具未注册 → `not-executed`(`tool-not-allowed` vs TS `unknown-tool` 是三份 native-runtime spec **原有**分歧,非本次引入)。
- **Q2 原子性**:三种注入点(Python 包 `Journal.append`、TS 在 `fsyncSync` 之后插 load hook、Rust 在 `succeed` 的 append/apply 之间打印)都**构不出**「回执已落盘、图按新事实删边」的窗口。
- **无第二处删边**。
- **永久提交失败**:journal 未损坏 → `cancel()` 能清空图(退路存在);journal faulted → 取消失败、等待保持 `running`——**这是对的**,假装结束会把没落盘的事实写成已结束。
- **缺 `aiohttp`**:常量精确匹配;同对象/等值拷贝/键序不同都通过,多一键或改字符串均为 `null`;装上依赖时提示不出现(改报 `transport`/`retryable: true`)。

## sol 复验三项修复:又两项阻断(2026-11-13)

**已关闭**:阻断 A 的非法 JSON 主问题(三语均 `failed`/`invalid-arguments`);阻断 B 的首次使用竞态(四 worker 对抗测试通过);阻断 C 的内联参数情形。

**新阻断 D — Rust 接纳槽位复用后失去互斥。**
`admission_gate` 复用同 ID 槽位时**没有更新 `alive`**:
1. 旧 Session S1(ID=X)建槽位 `(Weak(S1), G1)`,S1 被释放;
2. 新 Session S2 仍用 ID=X,`retain` 因 `key == id` 保留旧槽位、返回 G1,弱引用仍指 S1;
3. S2 一路持 G1 时,另一个 ID=Y 的接纳清理注册表,看到 X 的弱引用已失效 → 删掉 X 槽位;
4. S2 第二路找不到槽位 → 建 G2 → **两把锁并存,同一 session 同时进入临界区**。

不只是"多等一把锁",而是原子性缺口重现。源码交错证据,未动态复现。

**新阻断 E — 引用化参数未还原(两处:授权 + 构图)。**
`rawArguments` 超过 64KiB 时持久化的是 `argumentsRef` 标记串,不是原文。
- **Python 授权**:`observe.py:175` 直接把标记交给授权。70,051 字节原文验证:授权收到原文 `false`,策略拒绝原文 `true`,**实际复核放行 `true`**。
- **Python 构图(更严重)**:`wait_graph.py:108` 也直接解析这个标记。复用现有真实 SDK 夹具、仅在内存中给合法 observe JSON 加 70KB 前导空白 → **两次接纳后的图都是 `{}`,两条 observe 都 `running`,边已缺失**。这是受控协议夹具下的**动态反例**。
- **Rust**:`original_call` 取出的 `arguments` 可以是标记串,`current_execute` 原样交给授权;`wait_graph.rs:208` 直接解析持久化 `rawArguments`。静态确认。
- **TS 无此问题**:实际等待接纳记录直接保存原始字符串。

**附带变化(需裁定)**:TS `failArguments → failCall` 让 `ServiceError.code` 覆盖 `invalid-arguments`——宿主 `parse` 抛 `ServiceError('forbidden')` 时变成 `failed/forbidden`(改动前固定 `invalid-arguments`);Rust 将其归一为 `invalid-arguments`;Python 透传其 code。三语不一致。

**另需如实登记的已知限制**:
- Rust 接纳锁内同步调用宿主 `Authorize`;宿主若在回调中同步等待同 session 的另一条阻塞接纳 → 等待闭环,**当前无重入检测**。
- 未知工具 code:`unknown-tool`(TS) vs `tool-not-allowed`(Py/Rust)——三份 native-runtime spec **原有**分歧,不是本轮引入,但"既有分歧"不等于"三语相同"。
- journal faulted 后 `cancel()` 也失败、等待保持 `running`——这是正确的保守状态(不能伪造已持久结束),但意味着需要显式恢复,不构成可用性保证。

### 阻断 D/E 与宿主 parse 码:修复(2026-11-13)

| 缺陷 | 提交 | 做法 | 红证据 |
| --- | --- | --- | --- |
| D Rust 槽位复用失锁 | `e3d95d0` | 槽位键改为 **Session 对象地址**(`ptr::from_ref as usize`),不再用 `session_id`;槽位的 `Weak` 必须能升级到占该地址的 Session;地址被重占时**先改写弱引用再清理**,然后才释放注册表锁 | `reused_session_id_keeps_one_admission_gate`:改前 `count=2`(**两路同时进入临界区**);改后 `count=1` |
| E Python 引用化参数 | `8791bb2` + `23339e7` | 新共用 `evidence.original_arguments`;四处调用:授权复核、构图、`resume`、`_stored_wait` 旧记录回退 | 构图:改前 70KB 时图 `{}`、两条都 `running`;改后图 `{"A":["B"]}`、B 得 `wait-deadlock`。授权:改前复核收到 `marker:97`、策略放行;改后收到 70051 字符原文、策略拒绝 |
| E Rust 引用化参数 | `e3d95d0` | 新共用 `evidence::restore_arguments`;构图与 `current_execute` 已接 | `oversized_mutual_wait_is_still_a_deadlock` 改前两条 `running`、B 无 `wait-deadlock`;`oversized_execute_recheck_authorizes_the_original_text` 改前精确匹配次数 0 |
| 宿主 parse 拒绝码 | `8dd58e3` | Rust `prepare` 的 `parse` 分支改为 `parse(&value)?` 一律透传(原按 code 归一,非 `invalid-arguments` 全被改写) | 改前 `left: invalid-arguments` / `right: forbidden`;改后 `failed`/`forbidden`,details 是宿主给的 `{constraint:"host", reason:"not-allowed"}` |

**新增合同条款**:`e72a0d9`「宿主拒绝的参数不改成 SDK 的判定」——SDK 自己的 JSON/schema 失败用 `invalid-arguments`,宿主 `parse` 自己拒绝时**原样透传**其 code 与诊断。

**读回失败的统一处理**:artifact 缺失/摘要不符/声明长度不符/内容不是字符串 → `corrupt-session`(503),**不得**静默退回用标记串继续。

### 剩余两处参数还原(2026-11-13,`fd70bab`)

Rust 的 `resume`(`observe.rs:155`)与 `prepared_of`(`:507`)也已接 `restore_arguments`:

- `resume`:旧串行、`prepared` 不是对象 → 先还原再 `prepare`;已保存的 prepared 对象仍直接用,不读 artifact。
- `prepared_of`:`?` 放在 `keeps_edge` 匹配之前,`corrupt-session` 上抛;`invalid-arguments` 等原有留边错误仍 `Ok(None)`。`keeps_edge` 仍只有 `authorization-unavailable`/`forbidden`/`conversation-forbidden`/`invalid-arguments`/`observation-too-large`。

红证据:改前 `cold_resume_of_old_oversized_wait_keeps_target_b` 失败——标记被当成省略了 `conversationIds`,父级 observe **立刻 `succeeded`**,回执 items 同时含已失败的 A 和仍 working 的 B。改后 B 被按住时父级保持 `running`,放开后 items 只有 B。

**四套门禁**(Rust 用 `--test-threads=8` 避免 `session_list_inputs` 撞工具超时):

| 套件 | 结果 |
| --- | --- |
| Python | **1609 passed / 1788 subtests / 0 failed** |
| TypeScript | **2454 passed / 0 failed** |
| Rust 默认 | **121 目标 / 1416 passed / 0 failed** |
| Rust `--features mcp` | **121 目标 / 1428 passed / 0 failed** |

### 为什么 E 类缺陷只发生在 Python/Rust(归因更正)

**我最初的归因是错的。** 曾写「TS 从 `prepared` 读、受 `MAX_TARGETS` 约束所以不可达」——理由不成立:TS 的 `waitGraph`/`settleOne`/`resumeWait` 读的**也是 `rawArguments`**,三语读同一个字段。

**正确的可达性论证**(由独立探针确认):

| 语言 | 已接纳 `running` 记录里的 `rawArguments` | 结果 |
| --- | --- | --- |
| TypeScript | `admitCall` 把首次 `original` entry 的 `arguments` **直接写入**,未经 `referenceArguments`;标记只出现在 `declareRunning(..., false)` 占位与成功终态,而占位被 `suspendedCall` 的 `prepared !== null` 排除 | **正常已接纳等待的 raw 始终是完整原文** |
| Python | 写入时即引用化,标记进入 `rawArguments` | 缺陷成立 |
| Rust | 同 Python | 缺陷成立 |

探针证据:71,752 字节的 `observe(wait)` 接纳后,TS 的 `running.rawArguments` 等于完整原文、`history.arguments` 是 `argumentsRef`;`blockingTargets` 正确指向 B;`server.close` → 重开 → 冷读仍原文 → `recover()` 原等待 `completed`。

**根本差异**:TS 是「存储层引用化、调用记录保留原文」,Python/Rust 把标记写进 `rawArguments`。附带发现(既有限制,与本轮缺陷无关):TS 的 `rawArguments` 存在**两份持久**——`running` 记录里是原文、终态里有标记。

### 待收项(低,不阻断):marker 元数据类型校验三语不一致

形似 `{"argumentsRef","bytes"}` 但字段类型错的输入(`bytes="3"`、`bytes:-1`、`ref:7`):**Python 当普通内容原样返回,Rust 判 `corrupt-session`**。

判定:**以 Python 为准,Rust 应改成同样行为**。理由是可达性——这三种形状**不可能由崩溃产生**(journal 每批整记录落盘,崩溃不会把 `bytes` 从整数改成字符串),只能来自模型真的发出了那段 JSON(合法输入)或有人手改日志(不在保护范围)。判 `corrupt-session` 等于把模型的一次普通参数错误**误报成数据损坏**;而「原样返回」的后果有界:后续 schema 校验 → `invalid-arguments` → 零派发。

所以 TS 的 `prepared` 不可能被引用化,它的 `suspendedCall`(`state.ts:385`)与 `observe.ts:35` 因此不会读到标记。TS 已有的 `ownerPrepared`(`batch.ts:842-855`)只服务 `read_artifact` 的当前 read 检查,不覆盖 delegation——但那条路不需要它。

**`tool_events` 的 `argsDigest` 是刻意不还原**:三语 README 均写明「原 canonical `argumentsRef`/`bytes` 标记串未保存独立 raw 摘要时返回 null,不用 artifact 地址或标记文本冒充原摘要」。活动事件不应因读不到 artifact 而失败,也不该伪造摘要——这不是遗漏。

## 相邻事故(2026-11-13,另一 session 报告,不在本 change 范围)

宏观金融参考应用(`examples/macro-observatory`,部署在 ori5)的 loop 频道**运行 8.5 小时后被 SDK 的输入投影路径以纯 CPU 同步计算占死事件循环**,单次 `listInputs` ≥ **47 分钟**。

根因三层,全部在 SDK:

| 层 | 位置 | 问题 |
| --- | --- | --- |
| 1 | `typescript/src/storage/journal.ts` | `snapshot()`/`versions()` 每次从 `seq=1` **全量 JSON.parse**,无解析缓存、无 id 索引 |
| 2 | `typescript/src/session/inputs.ts` | `capture()` 的 loop 分支对每个 input **遍历全部 N 个兄弟**逐一 `versions()` |
| 3 | `typescript/src/session/inputList.ts` | 游标按**全历史位置**分页,最老 inputs 每页重投影 |

对照 `docs/design/runtime/16-timeline-branches.md`:16.1 规划的增量读取索引(`historyRef` + 分块序列索引)在 TS **未落地**;合同 `timeline-branches@0.1.0` 把它写成 **MAY**,TS 用全量重放满足等价语义。Python 已有 `_versions` id 索引、Rust 有解析缓存,但**三语共有「投影 1 个 input = 全状态物化 × N 兄弟」的乘性结构**。

另一 session 计划在 TS 语言目录内派发修复(批次解析缓存 + id→versions 索引 + `snapshot` 按 `untilSeq` 记忆化 + `capture` 兄弟扫描改索引查找),验收标准是「单页 `listInputs` 成本与 journal 批次数/input 数解耦」,用 22MB 真实 journal 作回归样本。**与本 change 的文件无交集**(本 change 未触碰 `storage/`、`session/inputs.ts`、`session/inputList.ts`),可并行。

**但本 change 新增的一条读取侧投影是同类结构**:冷开时为「已声明但无 call 记录」的调用补 `not-executed` 事实(Python `session/facts.py`、Rust `core/surface/facts.rs`)——**每次读都扫描同 turn 的 assistant 声明**。已提示对方一并观察。

## grok 第四轮终审:两条(2026-11-13)

**推翻我此前的一处裁决。** 我曾判定「形似 marker 但字段类型错」应以 Python 为准（原样返回），理由是「后续 schema 校验会拒绝」。**这个推理有洞**：构图路径 `wait_graph._wait_targets` **不做 schema 校验**，它直接 `json.loads` 取 `conversationIds`，取不到就当「省略 id」→**等全部直接 child**。

| 输入 | Rust | Python |
| --- | --- | --- |
| 精确 marker，文件缺失/截断/摘要不符/长度不符 | `corrupt-session` | `corrupt-session/503` |
| 两键都在但 `bytes` 是字符串 | `corrupt-session` | **原样返回标记 → `children_of` 返回 `[]` → 等全部 child** |
| 多一个 `extra` 键 | 当内联原文 | 当内联原文 |

修正后的判据：能到达构图的「形似 marker」只可能来自**持久化数据损坏**（模型发的怪参数会先在 `prepare` 的 schema 校验被拒成 `invalid-arguments`）。所以**统一为 `corrupt-session`**，不要静默降级。`extra` 键当内联原文是既定语法，保持不变。

**TypeScript 三个读取点未还原**:`waitGraph.waitTargets`/`blockingTargets`、`observe.settleOne`、`observe.resumeWait` 都直接消费 `call.rawArguments`。活路径目前安全——`admitCall` 把内存里的 `entry.arguments` 直接写入已接纳 `running` 记录,未经 `referenceArguments`;占位记录是标记但 `dispatchStarted: false`,`suspendedCall` 不选它。**但没有任何测试钉住这个前提**:一旦写入路径变化,图会静默扩大而非 `corrupt-session`。

**grok 确认通过的部分**:地址键复用排除(分配器确实复用了地址,`reused=true`;8 线程临界区重叠 1;退回旧算法会红)、槽位不泄漏(40 次接纳后表长峰值 1,12 活会话 12 槽,释放后下一次接纳清到 1)、未知 parse code 三语一致透传(代价:公开错误面不再封闭,符合 `e72a0d9`)、stop 归一化、等待边绑定结束事实、单 session 关闭、MCP 脱敏。

**还原开销**:Python 400 次约 70KB 标记 37.9ms(内联对照 0.3ms),fd 无泄漏;Rust debug 822ms 对 156ms,fd 8 对 8。每次构图重读重哈希,可测但非新失败窗口。

## 源码外分发包消费复验（2026-11-14，`HEAD=d61118b`）

| 语言 | 产物 | 大小 | 公开入口闭环 |
| --- | --- | --- | --- |
| TypeScript | `solaris-agent-0.1.0.tgz` | 2,469,753 B（936 文件） | `{status:"completed",output:"packaged-ok"}` |
| Python | `solaris_agent-0.1.0-py3-none-any.whl` | 344,875 B | `completed` / `packaged-ok` |
| Rust | `solaris-agent-0.1.0.crate` | 1,523,083 B | `completed` / `packaged-ok` |

三语都只经包根入口完成 define → create server → createSession → submit → wait；Rust 消费的是 `cargo package` 解包后的 crate 目录，不是仓库 path。

**examples 冒烟**：三语参考服务均能构建并启动，未带 token 的 `GET /channels/text/sessions` 均返回 `401` / `{"error":{"code":"unauthenticated"}}`。

### 发现并修复的打包缺陷：TS tarball 内含可直接运行的 HTTP 服务

Python wheel 与 Rust crate 通过「包内无 http」，**TS 未通过**：

```
package/examples/http-server.ts
package/dist/examples/http-server.js      ← 可直接 node 运行
package/dist/examples/http-server.d.ts
```

原因：`typescript/package.json` 无 `files` 也无 `.npmignore`，npm 把 `examples/` 与编译后的 `dist/examples/` 一并打包（根 `.gitignore` 的 `dist/` 不作用于子目录 `npm pack`）。公开 `exports` 只有 `"."`，所以闭环不受影响，但**与本次 change 的目的直接矛盾**。

**已修**（`8ae9d05`）：`files: ["dist/src"]`。

| | 文件数 | tarball 字节 |
| --- | --- | --- |
| 修前 | 936 | 2,469,753 |
| 修后 | **238** | **482,774** |

修后含 `dist/src/index.js`、`dist/src/index.d.ts`、`dist/src/core/prompts/{foundation/baseline.md,foundation/guard.md,compaction/summary.md}`；无 `examples`、`test`、`openspec`。**隔离消费复验通过**，且 `readOutput` 把协议返回值转大写证明围栏资产确实被读到（漏掉 `dist/src/core/prompts` 会让 generation 组装围栏失败）。

**仍登记、本次不做（不在本 change 验收内）**：`package.json` 无 `prepack`/`prepare`——`npm pack` 直接打包既有 `dist/`，若在 `src` 变更后忘记 build 会静默发出旧代码；建议发布门禁显式先 build。
