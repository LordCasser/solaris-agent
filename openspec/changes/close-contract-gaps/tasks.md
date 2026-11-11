# Tasks

按 proposal 顺序推进;审计先行坐实范围,已坐实的 B/C 与审计并行。每任务 Python 先行,TS/Rust 镜像;一个任务=一个语言一个行为。

## 审计

- [x] 全量 spec↔实现差距审计(sol,2026-11-10):根 12 spec/142 Requirement 逐条对照,**坐实 17 族 P0**。四候选全部坐实(配置技能 GET/PUT+skills+受限默认选择、blocked 续行被排除在恢复外、输入树额度须含全部后代而现仅原身份累计、loop 首次前停止+专用回执);旧待办重判 2 族升 P0(endpoint/child 压缩与摘要续做系 tool-conversations 条款、停止说明进上下文系 interactive 条款);**新发现 8 族**(工具声明上限/继承、执行上下文缺配置/代数/父身份、安全点缺 branchId/commitSeq 与 Rust rewind 声明、停止回执带 details、生成登记后重授权、多语言装配浅引用、loop 有限轮预算、委派族四项);排除误报 1(S7 原身份恢复累计已满足其条款)。新发现 8 族的条款引用来自审计,实现任务派发时逐项先验原文。

## 坐实的其余 P0 · 逐语言状态(2026-11-11 更新)

| 项 | Python | TypeScript | Rust |
|---|---|---|---|
| 配置读取/写入/接纳冻结(D1–D3) | ✅ | ✅ | ✅ |
| skills 发现与私有快照(D4) | ✅ | ✅ | ✅ |
| blocked 显式续行(D5) | ✅ | ✅ | ✅ |
| 输入树模型/工具额度(D7) | ✅ | ✅ | ✅ |
| loop 首次前停止+会话级回执(D6) | ✅ | ✅ | ✅ |
| 压缩触发:预算与 overflow 共用一次机会(D9) | ✅ | ✅ | ✅ |
| 中断摘要恢复续做(D9 后半) | ⬜ | ⬜ | ⬜ |
| 后续轮停止说明投影 | ✅ | ✅ | ✅ |
| conversation 级工具声明(继承/显式空集合/与 channel 求交) | ⬜ | ⬜ | ⬜ |
| 执行上下文三字段 | ✅ | ✅ | ✅ |
| 安全点 branchId/commitSeq | ✅ | ✅ | ✅ |
| 公开视图 capabilities.rewind | — | — | ✅ |
| 工具错误详情随原调用保存 | ✅ | ✅ | ✅ |
| generation 登记后重授权 | ✅ | ✅ | ✅ |
| 装配深冻结 | ✅ | ✅ | ✅(所有权) |
| loop 单轮期限/额度 | ✅ | ✅ | ✅ |
| 委派出生工具上限(D8①) | ✅ | ✅ | ✅ |
| 委派材料来源/消息唤醒/ask 扣额(D8 余三项) | ⬜ | ⬜ | ⬜ |
| 输出正文与传输流双上限 | ✅ | ✅ | ✅ |
| watch 背压与断点续订(下游反馈) | ⬜ | ⬜ | ⬜ |

## B 会话管理面(已坐实:session-service 四条 Requirement)

- [x] Python:create+metadata(原子首存/幂等首存/invalid-metadata)、open(404 不新建)、list(授权只读)、delete(delete 权限/静止判据/204/404/409/先移集合再清文件/中断不复活);动作词表扩 `{delete, configure}`;真实入口测试覆盖逐 Scenario。
- [x] TypeScript 镜像 B。
- [x] Rust 镜像 B。
- [x] 根 spec 动作词表段更新 `{create,submit,read,execute,cancel,rewind,delete,configure}` + 三语言 README 同步。

## C 实现指纹与 rebind(已坐实:session-service「Session 实现依赖和显式重绑定」)

- [x] Python:per-channel 实现标识(availableHash)与 session boundHash、view `implementation:{boundHash,availableHash,compatible}`、依赖变化不自动新实现恢复、rebind 入口(configure 权限/expectedHead+implementationHash/409/串行边界静止确认/首版仅 interactive/只影响后续输入);逐 Scenario 测试。
- [x] TypeScript 镜像 C。
- [x] Rust 镜像 C。

## A MCP 双路注册(用户已决断:双路 + 重连显式刷新跟随变化)

- [x] 合同修订:tool-conversations 重写「MCP 重连后定义变化」为刷新跟随,补 MCP 工具源工厂/统一执行事实/断连未刷新三 Scenario;设计 `design-mcp-tools.md`(含装配不同步连接的决策记录)。
- [x] Python:`define_mcp_tools` 同步声明 + `await source.connect()` 前置连接 + 同步装配校验 + `refresh_mcp_tools` 整体替换 + 轮首捕获面;`mcp` 可选依赖组(2.3.0);16 项定向测试(dcb2831)。
- [x] TypeScript:同形镜像,`@modelcontextprotocol/sdk@1.32.2` 可选 peer + 动态 import;16 项定向测试;全量 2148(9a66d28)。
- [x] Rust:`rmcp` 可选 feature + 同形镜像(fd574bd;6 项定向;串行锁隔离后五次稳定)。
- [x] 独立 review(grok-4.7)三项修复:实现哈希改取声明名(Python 5e56b2a / TS b12a3af / Rust 1ea832b),刷新不再判 drift;刷新关闭旧连接前排空在途调用(Python deb2e3e / TS f121e3c;Rust 原生即等待);TS 既有断言按新合同对齐(7a51257)。
- [x] 里程碑 M1 全量:Python 1234/0、TypeScript 2167/0、Rust 1109/0、Rust mcp 7/0。

## 批一·装配与身份面(审计坐实的最小项)

- [x] Python safe_points item 补 `branchId`/`commitSeq`(创建分支 + node.seq 派生;requestId 明确不派生)——8fbb723。
- [x] TypeScript safe_points 同形——f5edcaf。
- [x] Rust safe_points 同形——7146364。
- [x] Rust 公开视图补 `capabilities.rewind`(interactive/workflow true)——8fbb723。
- [x] Python generation 登记 attempt 后、发送前重授权——8fbb723。
- [x] TypeScript 同形——9b5e56b。
- [x] Rust 同形——4a8e161。
- [x] Python 装配深冻结(定义嵌套 JSON 深拷贝 + 容器快照;回调按引用)——bbe1d80。
- [x] TypeScript 装配深冻结(已交付,cd3bb7d)。
- [x] Rust 装配冻结:按所有权已满足(宿主无法在移交后改写已拥有值);本轮不改实现,登记为所有权保证。
- [x] Python 工具执行上下文补 `configurationKey`/`generation`/`parentConversationId`(9db65ac)。
- [x] TypeScript 同形 + 公开类型补三字段(9315178、f60f0f0)。
- [x] Rust 同形——77c1c05。


## 批二·配置/停止/压缩(按 design-config-resume.md 的独立裁决)

- [x] 独立裁决记录:`design-config-resume.md`(gpt-6.1-sol 与 grok-4.7 各自研判后交叉确认 D1–D9)。
- [x] 示例 Web 边界与 REST 约束(SDK 零 HTTP;示例仅 GET/POST,无参才 GET):`src/macro/http.ts` 重构 + 前端改造 + 文档 + example change(d8bbd1c、8c74564)。
- [x] D1 配置读取视图:Python(86cb348)、TypeScript、Rust(4123946)。
- [x] D2 PUT configure:Python(9829511)、TypeScript(46bce90)、Rust(4123946)。
- [x] D6 loop 首次接纳前停止:Python(3f7f1e3)、TypeScript(117337d)、Rust(64fcc9f)。
- [x] D9 触发部分 Python:预算与 endpoint overflow 共用一次压缩机会,child/调查同路(47cac91)。
- [x] D3 接纳冻结选择:Python(998781e)、TypeScript(b310268)、Rust(d90bed1);空选择不写字段的跨语言一致修正(d060b19/e505a50/8561b6c)。
- [x] D4 skills 发现/私有快照/按输入选择:Python(df0ce83);TS/Rust 待派。
- [x] D5 blocked 显式续行:Python(4eb637f);TS/Rust 待派。
- [x] D8 第一项(委派出生工具上限):Python(0c9cfbb);TS/Rust 待派。
- [ ] D8 其余三项(材料来源绑定/消息唤醒/ask 扣原 turn 额度)与 D9 中断摘要续做;conversation 级工具声明。loop 单轮预算已实现(逐轮 timeoutMs/limits),规范未要求总轮预算,不计缺口。

## 审计坐实的其余 P0

- [ ] (按审计结果逐项登记;每项 Python 先行→镜像,或证据充分时降级)

## 门禁

- [ ] 三语言全量、交叉独立 review×3(对照 spec 逐 Scenario)、源码外分发消费(管理面+rebind 面真实入口)、文档同步、独立提交。

## 下游反馈登记(2026-11-10,SuperAgent-master 真实模型联调)

- [x] 输出上限改造(已升级为双上限方案):语义量为主 + 传输字节兜底,`streamByteLimit` 可覆盖传输上限;根 spec 新增「输出正文与传输流各自有界」;Python/TS/Rust 均已交付。
- [ ] `watch` 断点续订:重订阅支持从已消费位置(commitSeq 水位)只发增量,或明确"重放 backlog"为合同行为;需先定断点语义,属共同合同改动,三语言同步。
- [ ] 明确 delta 预览是否计入 32 条通知预算,并在三语言 README 写清计数口径。

## 里程碑 M2(2026-11-10 复验)

- Python 1292/0(1626 subtests)、TypeScript 2207/0、Rust 1148/0、Rust mcp feature 7/0、example HTTP 7/0。
- 两处回归已定位并修复:Python 空 selection 改写历史字节(d060b19);Rust loop 并发失败为测试时钟隔离缺陷(`tests/loop.rs` 两个用例缺 CLOCK_LOCK,11552ed),非实现回归。

### 2026-11-11 追加:流式响应可诊断性(已核实)

- `python/src/solaris_agent/llm/chat_completions.py:271` 对 `200 + 非 text/event-stream` 直接抛 `ModelError("invalid-stream")`,不解析 JSON 错误体;三语言同形。下游在并发 ask 时遇到网关 `200 + application/json` 错误体,只能看到 `invalid-stream`,无法判断是否重试。
- 待办:非 SSE 响应体可解析为 `{"error":{...}}` 时,给出可判定的稳定码(区分"上游明确报错"与"帧形状不符"),并按上游错误分类设置 `retryable`;不引入全局宽松解析开关(避免 prepared/授权语义随配置漂移)。tool_calls delta 的 `index` 缺失仍应拒绝(参数拼装正确性优先),`type` 缺省可视为 `function`。

### 2026-11-11 追加:作用域语义已核实(无需改动)

- `investigationRef` 在 Python `core/surface/fact_scope.py` 经 `index.program(root, canonical)` 与 `tree[0] == root` 过滤,确实聚合调查根及其全部后代;推荐宿主使用 activity 返回的不透明引用,不要手工拼 `conversation:*`(实现对内部 key 较宽松,不构成可依赖接口)。
- `read_artifact` 只接受回执发出的不透明 `artifactRef`;虚拟路径 `/artifact/...` 属 `read_file` 面。不提供 `path → ref` 解析,否则会重建存在性探测面。

### 2026-11-11 追加(已核实):工具参数错误缺字段信息

- 现状:Python `core/tool/receipt.py:25` 的模型可见文本固定为 `Tool error: {code}.`;`core/tool/arguments.py` 的 `invalid-arguments` 不带字段路径与约束。模型拿不到可自我修正的信息,会重复同一错误。
- 待办:工具错误文本在有可判定原因时追加**有界**细节(字段路径 + 约束摘要,如 `arguments.q: expected string`),`code` 保持不变;公开事实与活动投影同样可读到该摘要。约束:不泄露正文/凭证,长度上限与现有正文上限一致;三语言同步。
- 第 1 项(非 SSE 响应分类)已在上一节登记;第 3 项(内部 key 宽松)确认为未定义行为、不收紧、不立兼容面。
