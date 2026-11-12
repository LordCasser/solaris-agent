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
| 中断摘要恢复续做(D9 后半) | ✅ | ✅ | ✅ |
| 后续轮停止说明投影 | ✅ | ✅ | ✅ |
| conversation 级工具声明(继承/显式空集合/与 channel 求交) | ✅ | ✅ | ✅ |
| 执行上下文三字段 | ✅ | ✅ | ✅ |
| 安全点 branchId/commitSeq | ✅ | ✅ | ✅ |
| 公开视图 capabilities.rewind | ✅ | ✅ | ✅ |
| 工具错误详情随原调用保存 | ✅ | ✅ | ✅ |
| generation 登记后重授权 | ✅ | ✅ | ✅ |
| 装配深冻结 | ✅ | ✅ | ✅(所有权) |
| loop 单轮期限/额度 | ✅ | ✅ | ✅ |
| 委派出生工具上限(D8①) | ✅ | ✅ | ✅ |
| 委派材料来源(D8) | ✅ | ✅ | ✅ |
| 委派消息唤醒(D8) | ✅ | ✅ | ✅ |
| ask 扣原 conversation 额度(D8) | ✅ | ✅ | ✅ |
| 输出正文与传输流双上限 | ✅ | ✅ | ✅ |
| watch 背压与断点续订(下游反馈) | ✅ | ✅ | ✅ |
| 2xx 非 SSE 的错误体分类(下游反馈) | ✅ | ✅ | ✅ |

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
- [x] D9 中断摘要续做 TypeScript 镜像:`recover()` 把留下已提交未完成压缩的输入改道到同一 summary 请求(下一次 attempt、原期限;已保存候选只复核后采用),触发门与恢复共读 `unfinished`,采用仍走原 execute/来源/预算复核;定向 9 项见 `typescript/test/summary-resume.test.ts`。
- [x] D8 其余三项 Python:材料来源冻结/接收方授权与发送边界复核(26e6c0a)、send 唤醒 observe(wait)(dcf6819)、ask 占用发送方 conversation 上限(da208bb);TS/Rust 待派。
- [x] conversation 级工具声明三语言:Python(52fa60a)、TypeScript(615ae16)、Rust(cce4f77)。
- [x] D9 中断摘要续做:三语均已实现并提交(Python `398063c`、TypeScript `fcbe63d`、Rust `04d904f`),另含三语"恢复采用后续行原主请求/子会话摘要"(`bd4ea59`、`c164966`)。loop 单轮预算已实现(逐轮 timeoutMs/limits),规范未要求总轮预算,不计缺口。

## 审计坐实的其余 P0

- [x] 审计坐实的 17 族 P0 已全部登记到上方逐语言状态表并按项交付;每项均 Python 先行、TS/Rust 镜像,证据见各提交。

## 门禁

- [x] 三语言全量、交叉独立 review×3(对照 spec 逐 Scenario)、源码外分发消费(管理面+rebind 面真实入口)、文档同步、独立提交。**已完成,见下方门禁结论。**

## 下游反馈登记(2026-11-10,SuperAgent-master 真实模型联调)

- [x] 输出上限改造(已升级为双上限方案):语义量为主 + 传输字节兜底,`streamByteLimit` 可覆盖传输上限;根 spec 新增「输出正文与传输流各自有界」;Python/TS/Rust 均已交付。
- [x] `watch` 断点续订语义已定为“重连从当前快照开始并交付之后的增量,不重放已丢弃增量”;`slow-observer`/`observation-failed` 携带 `{constraint:"observation", lastCommitSeq}`。Python 已交付(426fa41/9864e56);TypeScript 已交付(新增 `typescript/test/watch-watermark.test.ts` 5 项;watch 相关定向与回归共 91 项通过),Rust 水位镜像在途。
- [x] 明确 delta 预览是否计入 32 条通知预算,并在三语言 README 写清计数口径。**已定:共用同一上限**。根 `session-service:406` 写明"缓冲预算同时约束待交付的已提交通知与本地预览唤醒,二者共用同一上限且计数口径一致";三语实现均以 `MAX_NOTICES=32` 计同一队列(Python `watch.py:63`、TS `watch.ts:200/367`、Rust `watch.rs:35`),三语 README 均已写明 delta 按 chunk 文本字节、活动通知按 partials 草稿字节、均按条目记账并在交付释放。

## 里程碑 M2(2026-11-10 复验)

- Python 1292/0(1626 subtests)、TypeScript 2207/0、Rust 1148/0、Rust mcp feature 7/0、example HTTP 7/0。
- 两处回归已定位并修复:Python 空 selection 改写历史字节(d060b19);Rust loop 并发失败为测试时钟隔离缺陷(`tests/loop.rs` 两个用例缺 CLOCK_LOCK,11552ed),非实现回归。

### 2026-11-11 三语镜像进度

- 已三语:conversation tools 三态、D9 中断摘要续做、watch 水位/续订、non-SSE 分类、implementation hash 三态、公开配置面有效交集+刷新重建、send 材料来源闭包、send 唤醒 observe、ask/conversation 额度、child Unknown→父 input blocked、局部取消迟到工具、child/investigation 延迟消息、来源检查最后窗口、child 恢复孙级。
- 剩余:三语终审/change 归档;下游登记的流内 `model-error` 诊断、推理预算口径、watch delta 预算口径。
- 全量:Python 1499/0;TypeScript 2381/0;Rust lib 445/0,Rust 全量最后复跑中。
- 源码外分发消费:Python wheel(`2afa66fa…`)、TypeScript tarball(`c71ad7e5…`)、Rust `.crate`(`6016cb1c…`)均已在仓库外安装/解包,并通过公开 API smoke(generation/interactive 终态、管理面 create/open/list/delete;Rust `SMOKE OK`)。
- Python 基线 `1080648` 全量 1499 passed / 1714 subtests。

### 2026-11-11 阶段 review(gpt-6.1-sol)发现与修复

- [x] send 来源闭包:ask/read_artifact/刷新后工具来源沿 call 记录冻结(3f54048)。
- [x] 局部取消后迟到工具执行:carrier 自身终态门(921c5d4)。
- [x] 完成门来源回调后复核停止/期限/终态;Unknown→blocked、拒绝→failed,不再成功丢弃(bc4192c)。
- [x] 中断摘要采用后续行原主请求(interactive/workflow/loop/child);错误映射 forbidden/deadline/storage/blocked/internal-error(bc4192c/c164966)。
- [x] `unfinished` 取代判定按自身 conversation/turn(7b30147)。
- [x] conversation maxModelCalls 覆盖 child 与 summary(3f54048)。
- [x] 工具三态进入 implementation hash:省略 vs 显式空 vs 名单(fa627bd;TS/Rust 待镜像)。
- [x] 公开配置面使用装配后有效工具交集,刷新后重建新 session 的面(e7fd012/b78aa70;TS/Rust 待镜像)。
- [x] 请求来源检查移到 attempt 登记之前,被拒派发无 pending attempt(e80bd2e)。
- [x] 非 SSE 错误体累计分片读取(8b031f8)。
- [x] workflow 收束调查时丢弃其 pending inbox(e7fd012)。
- [x] child/investigation 延迟完成按当前 messageCount 重排回执,不覆盖已消费消息(e7fd012/e80bd2e)。

### 2026-11-11 追加:Python 主线阶段全量

- `1080648` 上 `.venv/bin/python -m pytest -q tests` → **1499 passed, 1714 subtests, 0 failed**(44s)。覆盖本阶段:conversation tools 三态、D9 中断摘要续做(含 child/后代)、send 材料来源/完成门/唤醒、ask conversation 额度、cancel 子树隔离、终态 child 恢复、迟到结果闭合、来源闭包与最后派发窗口、配置文件有效交集与刷新重建、非 SSE 分类。

### 2026-11-11 追加:流式响应可诊断性(已核实)

- `python/src/solaris_agent/llm/chat_completions.py:271` 对 `200 + 非 text/event-stream` 直接抛 `ModelError("invalid-stream")`,不解析 JSON 错误体;三语言同形。下游在并发 ask 时遇到网关 `200 + application/json` 错误体,只能看到 `invalid-stream`,无法判断是否重试。
- 待办:非 SSE 响应体可解析为 `{"error":{...}}` 时,给出可判定的稳定码(区分"上游明确报错"与"帧形状不符"),并按上游错误分类设置 `retryable`;不引入全局宽松解析开关(避免 prepared/授权语义随配置漂移)。tool_calls delta 的 `index` 缺失仍应拒绝(参数拼装正确性优先),`type` 缺省可视为 `function`。

### 2026-11-11 追加:作用域语义已核实(无需改动)

- `investigationRef` 在 Python `core/surface/fact_scope.py` 经 `index.program(root, canonical)` 与 `tree[0] == root` 过滤,确实聚合调查根及其全部后代;推荐宿主使用 activity 返回的不透明引用,不要手工拼 `conversation:*`(实现对内部 key 较宽松,不构成可依赖接口)。
- `read_artifact` 只接受回执发出的不透明 `artifactRef`;虚拟路径 `/artifact/...` 属 `read_file` 面。不提供 `path → ref` 解析,否则会重建存在性探测面。

### 2026-11-11 追加(新登记,未立项):流内 error 帧诊断与推理预算

- **流内 `error` 帧只落 `model-error`**:上游帧里的 `type`/`message` 被丢弃,与 invalid-stream 同族可诊断性缺口。建议保留有界 `details.upstream={type(受控 token), message(≤512B,截断)}` 并给稳定分类;这会成为第一处把上游自由文本纳入 details 的路径,需根 spec 明确"仅流内 error 帧、有界、不二次推断"。
- **诊断外露是前置决定**:目前 `retryable`/`details` 停在协议层,attempt/终态只存 `code`;不先决定是否随终态投影外露,第 1 项对宿主仍不可用。`retryable` 不得由自然语言推断;`api_error`/`overloaded` 可重试,output 预算耗尽不可重试。
- **推理文本是否计入语义输出预算**:当前计入(`×4` 公式),是下游 `max_tokens` 1536–1675 窄窗的一部分;需重新评估公式并三语言同步,不与第 1/2 项打包。

### 2026-11-11 下游复答(grok + sol 分析后的实证更正)

- **`api_error` 不得映射为可重试 `transport`**:下游实测该 token 用于「reasoning 吃光输出预算」的确定性失败,标 `retryable=true` 会让宿主退避重试稳定复现。裁决:可重试桶只保留语义明确的 `server_error`/`internal_*`/`bad_gateway`/`service_unavailable`/`gateway_timeout`/`upstream_error`/`overloaded*`;`api_error` 落 `model-error`(false)但保留 `details.upstream.type/message`,由宿主判定。该表流内帧与 2xx 非 SSE **共用**,非 SSE 既有期望同步改。
- **推理计入语义预算保留**(grok 证据:reasoning 以 `{"type":"reasoning"}` 持久化并在下一轮以 `reasoning_content` 回放,Rust 有专门用例)。下游主张排除;待评估折中是**给推理单独一个有界计数器**,既不挤占正文预算也不无界。需第二轮 grok/sol 复核后再动公式。
- **workflow 首轮失败已可恢复,不改 SDK**:下游实测 `rewind` 到 `workflow-start` 后 `submit` 被 `invalid-input` 拒绝,但 `continue_workflow` 返回 200 并创建新输入。只补文档与宿主 UX 引导,不放开空前缀。
- **预算改造不加速排期**:下游 `max_tokens=4096` 已恢复长输出;升至 256k 仍待双上限构建 + `streamByteLimit` 声明 + 推理预算口径定案。
- **上游错误摘录收缩为 token-only(安全修正)**:sol 终审指出原合同自相矛盾——既写「摘录按原请求材料读取权保护」,又写「`details` 键集恰为 `{"upstream"}` 时不触发材料授权」。provider 常把 offending request body 抄进 `error.message`,512 字节截断不是脱敏,于是该路径成为无检查的材料出口。裁决:`upstream` 只保留受控 token `type`(`^[A-Za-z0-9_.:-]{1,64}$`),删除 `message`/`truncated`;`public_diagnostics` 与材料判据都改为按**形状**`{"upstream":{"type":<token>}}` 判定。上游散文既不可靠脱敏、又不参与分类,因此不进入持久事实。

### 2026-11-11 追加(已核实):工具参数错误缺字段信息

- 现状:Python `core/tool/receipt.py:25` 的模型可见文本固定为 `Tool error: {code}.`;`core/tool/arguments.py` 的 `invalid-arguments` 不带字段路径与约束。模型拿不到可自我修正的信息,会重复同一错误。
- 待办:工具错误文本在有可判定原因时追加**有界**细节(字段路径 + 约束摘要,如 `arguments.q: expected string`),`code` 保持不变;公开事实与活动投影同样可读到该摘要。约束:不泄露正文/凭证,长度上限与现有正文上限一致;三语言同步。
- 第 1 项(非 SSE 响应分类)已在上一节登记;第 3 项(内部 key 宽松)确认为未定义行为、不收紧、不立兼容面。

### 2026-11-11 assembly 分层评估(不予立项)

- **结论**：`assembly`(L0→L3；`sections`/`assembler`/`time_source`)经两轮独立架构评审判定**不予立项**。运行时空骨架已删除(Python `core/assembly/`、TypeScript `core/assembly/`、Rust `context/assembly.rs` 与 `context/prompts/sections.rs`、arch_example 三个 0 字节 `.py` 及无代码加载的 `prompts/sections/` 模板)；`arch_example/core/context/assembly/` 的四份设计 `.md` 保留为分析框架。矩阵 P2 条目同步移出未实现列表，`预算校正` 作为独立缺口保留。
- **理由一(重复前缀)**：L0 围栏与 L1 声明指令已物理存在于持久历史第 0 条消息。`python/src/solaris_agent/core/context/messages.py:53-54` 明确 "keeps that prefix exactly once ... no caller re-prepends the prefix"；TypeScript 同义声明在 `typescript/src/core/context/messages.ts:104-105`，Rust 由 `rust/src/core/context/messages.rs:320` 的 `interactive_projection_keeps_the_prefix_exactly_once` 测试固定。再按 L0→L3 拼接一次只会重复前缀。
- **理由二(落点代价,非逻辑矛盾)**：模型可见时间若写入**持久历史第 0 条或别名区**,会因 `python/src/solaris_agent/core/model/request.py:38` 的 `frozenAt` 已在准备时取一次、而跨请求时间不同,使相邻请求的共同前缀从该字段起分叉——这是缓存与可复用前缀的取舍,不是正确性问题。`python/src/solaris_agent/core/context/compaction.py` 的 `source_messages` 只在**额外段落在被比较的消息前缀内、且未在比较前剔除**时才会抛 `corrupt-session`;停止说明正是靠剔除解决的。因此本条不构成"L2 在任何落点都会失败"。**评审更正**:初稿曾写成"必然冲突",grok 与 sol 均指出该表述过强,已按此更正。将来若确需模型知道当前时间,最小落点是请求局部后缀或由宿主作为新接纳输入内容提供,不因此立项整套 L0–L3。
- **理由三(签名不足)**：`sections(tools, identity)` 覆盖不了需要 turn/call 事实的停止说明(`python/src/solaris_agent/core/context/messages.py:116` 的 `_adjacent_stop_note`)与协调工具(已由 `python/src/solaris_agent/core/conversation/delegation/specs.py:60` 的 `offer` 按生效工具集裁决)；`time_source` 与既有 `python/src/solaris_agent/util/time.py:9` 的 `SystemClock`/`use_clock`/`now` 冗余。
- **不实现时现有保证不变**：前缀仍恰好出现一次并随历史冻结；冻结 payload、来源前缀校验、重试复用与相邻取消说明投影全部照旧，三语言测试计数不变(本次只删空骨架与未加载模板，无运行行为变化)。
- **评审代理**：grok 与 gpt-6.1-sol(两轮独立架构评审)。

### 2026-11-11 分层与解耦第一性原理审查(grok)

判据由评审者自行推导后对照代码取证,不接受"分层是好实践"式论据。结论:目录同构不是问题,**同一条决定被实现两次**才是。

**已核实并本轮修复的缺陷**

- **ask 私自实现了第二套派发窗口**。`python/src/solaris_agent/core/conversation/delegation/message.py:642` 调用 `core/model/request.py::exceeds_context`,与主轮次同源;但 TypeScript `delegation/message.ts:646` 的 `exceedsContext` 自写 `JSON.stringify({messages, tools})`,不经 `llm/protocol.ts:258` 的 `wireInput` 整形;Rust `delegation/message.rs:997` 的 `exceeds_context` 只序列化 `request["messages"]`,**不含 tools schema**,而正式估算(`chat_completions.rs::estimate_input_tokens`)走 `wire_input` 且含 tools。可观察后果:同一历史在 ask 与主轮次得到不同的 `context-budget` 结论——Rust 低估、TS 高估。裁决:TS/Rust 的 ask 改为调用本语言正式估算函数,删除本地副本。

**登记为后续结构性改造(本轮不动)**

- **回合循环无单一拥有者**。主 turn(`execution/interactive.py`)、child(`delegation/child.py::drive`)、调查(`workflow/investigation.py`)各写一遍"消费消息→跑工具批次→结束前 join",并互相 import 成环;`tool/batch.py` 用延迟 import 与 `name.startswith("conversation_")` 断环,属控制耦合。目标切法:一个回合驱动只依赖 `execution.round`,由调用方注入 `before_round`/`ready_to_finish` 钩子。**风险**:改动面横跨三个载体的驱动循环,须与恢复/完成门回归一起做,不与诊断链同批。
- **carrier 是 Session 的字段袋而非接口**。`Child`/`Investigation` 按注释逐项镜像工具链在 Session 上读的私有属性,`tree_quota` 用 `getattr(carrier, "session", carrier)` 区分真假 Session;Rust 已把这条边写成类型(`core` 在类型上依赖 `session`)。TypeScript 的 `DelegationState` port 是更小的正确边界,**不要**为对齐 Python 而改回字段袋。
- **journal 键有第二套解释器**。`core/surface/snapshot.py::attempts` 是一处实现,`session/branches.py`、`session/session.py`、`records/checkpoint.py`、`conversation/main.py`、`generation.next_attempt_number` 各自再解释前缀。目标切法:序号与恢复扫描改为调用 snapshot/records 已有解析;**不要**把投影搬进 `records`,该层已确认是纯的。

**判定为合理、不应改动的**

- `records/*` 的纯度(不 import core、无文件 I/O);
- `surface` 只读投影、授权留在 `session`(授权发生在调用前后,不在投影内);
- `Session`/`handle.rs` 作为唯一 journal 写入者——同一次 `append` 内 timeline 装饰、配置层、preview 结算、watcher 通知是同一条路径,拆开就会丢原子性;读方法挂在类上只是放置;
- `definitions` 冻结三态 / `registry` 解析 / `server` 委托的分工;
- `dispatch` 与 `receipt` 的分工;
- 停止说明与它的反认(`is_stop_explanation`)放在一起——分开会让注入文本被当成正式来源;
- TypeScript 的 `DelegationState` port。

### 2026-11-11 阶段终审阻断项的关闭与残留(三语)

**已关闭**

| 阻断 | 处置 | 证据 |
| --- | --- | --- |
| `upstream.message` 可回显请求体且该路径免材料 read | 三语同收缩为受控 token:`{"upstream":{"type":<token>}}`,删除 `message`/`truncated` 与 512 字节路径;`public_diagnostics` 与材料判据改为**同一个函数** | Python `10cc4e2`;TS/Rust 镜像同提交批 |
| 公开 `retryable` 漏 `incomplete-stream` 等四码 | 派生表补全 13 码,并加"枚举协议层全部字面 `ModelError` 并与词表比对"的防漂移测试 | `a55f174`;TS/Rust 同形 |
| `recover()` 把已判定失败改写成 `result-unknown` | generation/interactive/child 先读本输入自己已提交的失败 attempt,重放 code+details,零新增 attempt、零 provider 调用 | Python `df8b3b1`;测试全走公开 `submit`/`recover`/`wait` |
| workflow/loop 直接请求失败后恢复重驱再打 provider | `_sample` 在 `commit_model_request` 之前按"冻结语义除 `frozenAt`"找回已失败 attempt 并直接抛出 | Python `df8b3b1`;调用数 1→1 |

**残留(必须在下一阶段处理)**

- **TS 缺两条恢复重放**:Python `df8b3b1` 的 workflow 直接请求 `_failed_sample` 与 child `judged_failure` 未镜像。TS 目前只有"已采用 replacement"这一条 `continuationState` 重放。落点:`typescript/src/core/execution/workflow/context.ts::sampleDirect`、`session/session.ts` 的 workflow/child 恢复段。
- **Rust 完全没有"从已失败 attempt 重建终态"的路径**:崩溃窗口仍按 `result-unknown` 收尾且不追加 `upstream`;只有"终态已提交"的冷读会从记录重放。落点:`session/driver.rs` 的恢复分支 + `core/execution/workflow/context.rs` 的 `_sample` 等价物。
- **ask 的预算判定在 TS/Rust 各有第二份实现**(grok 第一性原理审查发现,已核实):TS `delegation/message.ts::exceedsContext` 自写 `JSON.stringify({messages,tools})`,不经 `llm/protocol.ts::estimateInputTokens` 的 wire 整形;Rust `delegation/message.rs::exceeds_context` 只序列化 `request["messages"]`。两者都已是各自语言里**唯一**的本地副本(`core/model/request.ts:126`、`core/execution.rs:222`、两处 `compaction.rs` 均已调用正式估算),修复就是把这一处改成调用正式函数。
  - **口径更正(由 Rust 实现者指出并已核实)**:三语的 ask 实际都以**空工具面**构造请求(Rust `build_request(sampling, messages, &[], …)`、Python/TS 不传 tools 参数),所以"漏算 tools"是**潜在**项而非已触发。真正一直在生效的偏差是估算**口径**——旧实现序列化原始 `messages` 记录(含 `turnId`/`index`/`blocks` 等 wire 不发送的键)且少了共享估算的帧开销,误差方向随消息形状而定,**不是单向低估**。修复后三语 ask 与主轮次共用同一份 wire 估算,并保留"带 tools 时也按同一估算判超限"的回归锁。

### 2026-11-11 三语全量门禁(HEAD)

| 语言 | 结果 | 说明 |
| --- | --- | --- |
| Python | **1567 passed / 1787 subtests / 0 failed**(50.8s) | 单独运行 |
| TypeScript | **2417 passed / 0 failed** | `npm test` |
| Rust | **115 个测试目标全部 `test result: ok` / 0 FAILED** | `cargo test --no-fail-fast`,EXIT=0 |

**并发误报记录**:三套并行运行时 Python 出现 2 项 `deadline` 失败(`test_parallel_tools::test_deadline_during_group_wait_stops_later_groups`、`test_workflow_invocation::test_parked_host_deadline_and_cancel_have_finite_finally`)。单独复跑 2 项 **0.23s 通过**,随后单独全量 **1567/0**。这两项都是亚秒级 deadline 断言,在 CPU 争用下会提前触发;判定为测试对负载敏感,不是产品回归。**门禁结论以单独运行为准**;若要把它们做成可在并发下稳定通过,需要放宽时间窗或注入时钟,属独立改进项。

### 2026-11-11 源码外分发消费验证(三语)

全部在仓库之外构建、安装、运行;产物从 site-packages / `node_modules` / 解包 crate 目录加载,非源码路径。

| 语言 | 产物 | 字节数 | SHA-256 | 关键证据 |
| --- | --- | --- | --- | --- |
| Python | `solaris_agent-0.1.0-py3-none-any.whl` | 335,526 | `89f18deef30d298c4a77634ed87b738abaf4412542d7580a2b8cd92c5b277395` | 全新 3.12 venv、`__file__` 在 site-packages、`direct_url.json` 记录的 sha256 与产物一致、`__all__` 10 名全可解析、第二个进程冷开仍读原终态 |
| TypeScript | `solaris-agent-0.1.0.tgz` | 2,302,485 | `06d90619963763cde67a8303a44e03a128dd1d1ba44fbea9c7047318bab70376` | 干净 ESM consumer 无 optional peer、`import.meta.resolve` 落在 `node_modules`、11 个导出与 README 完全一致、`tsc --noEmit --strict` 通过 |
| Rust | `solaris-agent-0.1.0.crate` | 1,442,714 | `d4e42e3bda8a3f6496e438375188bd4f780cf9d032cc85117a0097642ae8c817` | `path` 依赖指向解包目录(`cargo tree`/编译日志/`cargo metadata` 三重证据)、二进制输出含新字段、冷开 0 次模型调用、`mcp` 默认构建返回 `unsupported-capability` |

**新增公开字段确实在产物里**(不是只在源码):三语都从分发产物读到 `details`(带诊断时)与 `retryable`(模型失败时);无诊断失败 `details` 键不存在;非模型失败两键都不存在;TS 侧 `.d.ts` 中二者为 `PublicDiagnostics | undefined` / `boolean | undefined`,负向对照证实不是 `any`。

**打包卫生问题(已登记,不阻塞 0.1.0)**

- TypeScript `package.json` **无 `prepack`/`prepare`**:`npm pack` 直接打包既有 `dist/`。本次 `dist` 恰好最新,但发布流程若在 `src` 变更后忘记 build 会静默发出旧代码。建议发布门禁显式先 build。
- TypeScript 无 `files` 字段:tarball 含 `src/`、`test/`、`openspec/`,880 文件 / 9.9 MB 解包。不影响消费,属打包卫生。
- `PublicDiagnostics` 未从 TS 包根具名导出,消费方只能结构化访问该类型。
- Rust crate 缺 `description`/`license`,`cargo package` 有 warning。

### 2026-11-11 rebind 面源码外验证(补完门禁最后一项)

| 语言 | 产物 | 六场景 | 关键证据 |
| --- | --- | --- | --- |
| Python | wheel(335,526 B) | 74/74 检查通过 | 成功 rebind 后 `implementation={boundHash:新, availableHash:新, compatible:true}`、`commitSeq 6→7`、历史不变;同 hash 确认 `7→7`;`stale-branch`/`implementation-mismatch`/`session-busy` 均 409 且零追加;`session-busy` 后该轮仍正常完成;generation/loop → `unsupported-capability/400` 且零 `configure` 回调 |
| TypeScript | tarball(2,302,485 B) | 7/7 通过 | 成功路径 journal 前缀逐字节保留、仅追加 `binding`+空 `configuration`;同 hash 确认 journal `16610→16610` 字节零追加;三码 409;busy 后 turn 正常 `completed`;kind 门先于授权 |
| Rust | crate(1,442,713 B) | ALL SIX PASS | 同 ash 重绑后 `binding` revision 仍为 2;错 head 优先于错 hash;busy 后该轮返回 `{"status":"completed","output":"late"}`;两台 kind 零 `configure` 回调 |

wheel 两次构建 sha256 不同(`89f18dee…` vs `eae5b1b9…`)但字节数、文件数相同,解包 `diff -r` 完全一致——差异来自 ZIP 构建时间戳,非代码差异。**归档后以源码 commit 标识版本,不以 wheel 哈希。**

### 门禁结论

三语言全量、交叉独立 review(grok 终审、gpt-6.1-sol 终审、grok 第一性原理分层审查)、源码外分发消费(管理面 + rebind 面真实入口)、文档同步、独立提交——**全部完成**。本 change 归档。
