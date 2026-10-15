# DeepSeek Harness：Cordis 插件生命周期、DI 与热重载的历史坑

研究基线：deepseek-ai/deepseek-harness @ `571902028a75c64c1d767f4ae5fd099485f0ddf0`。本报告依据本地完整可达历史（22,273 commits）、关键提交的实际 parent diff、当前实现与回归测试源码。仅静态阅读，未安装依赖、未执行 Harness 或其测试；“测试覆盖”表示仓库中存在相应断言，不表示本次运行通过。

## 结论先行

1. Cordis 的核心价值不是一个插件列表，而是把服务依赖、调用上下文、注册资源的 owner 和卸载连起来。其复杂性也正来自这四者并不等价：`inject` 负责激活条件，traceable context 决定调用与 effect 所有权，注册句柄负责精确撤销，资源关闭仍需显式排序。
2. “所有贡献都作为 effect 注册”是必要条件，远非充分条件。历史上有注册发布先于 rollback、setup 中重入卸载、异步 cleanup 提前脱离 owner、disposer 捕获错误 id、dispose 后句柄重新注册，以及 provider 等待消费者但兄弟 disposer 提前关闭资源等不同失败模式。
3. 这份 DSH 的 vendored Cordis **不是**此前考察的 upstream Cordis `9aa1415af032f9a8f48253e7138a518da0dc7ed0`。DSH 的 `Fiber._unload()` 没有 upstream 当前版本的 provider-wide dependents 等待屏障；不能把后者的生命周期保证写成 DSH 已具备。
4. “热重载失败会回滚”不能当作统一承诺。当前配置树变更是非事务的；源码模块 replacement 有局部恢复；profile 包文件升级有意停止旧代码、报告失败并等待下一次正确配置。三种流程必须分别对用户报告。
5. 可独立观察的工程亮点是**明确所有权的注册 API + 实际 Loader 组合测试 + 受控 promise 的时序回归**。Node 私有模块缓存 HMR、任意 YAML 表达式与跨库 volatile schema 则各自引入更强的平台、信任与维护前提。本页不替尚未明确的 Solaris 需求选择架构。

相关总览：[Cordis 插件架构研究](../cordis/architecture-overview.md)。本页补充失败历史与反例，不替代总览。

## 当前实现分层

- `vendor/cordis`：Context、Fiber、Registry、ReflectService、EventsService。注入服务的 provider 代次改变会重启 consumer；`ctx.effect()` 管资源；同级 effect 卸载并发，单个 generator effect 内的 disposer 逆序串行。
- `vendor/loader`：Entry/EntryGroup/EntryTree，把 YAML row 变成 fiber；保存 raw config、处理 inject/isolate、按 plugin export 规范归一化。异步加载完成不自动等于激活成功。
- `vendor/include`：读取 YAML/JSON、overlay patch、初始化与持久写回，承担文件级解析容错；不提供整棵运行树事务。
- `packages/boot/app-boot`：实际启动、profile 合成、激活审计、错误归因、部分启动清理。
- `packages/boot/hmr`：DSH profiles 实际用的 `dsh-hmr`，串行化源码与 profile reload；它与仍保留的 `vendor/hmr` 不是同一个实现。
- `packages/core/scope` + `system-prompt`：按调用 context 派生全局/作用域贡献层，提供 named shadow、anonymous append 和精确撤销。
- `packages/llm/llm`：adapter 路由、目录和查询贡献，以 registration handle 支持原位替换；请求准备另行绑定 adapter generation。

来源：[docs/architecture.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/docs/architecture.md)；[vendor/README.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/README.md)；[packages/boot/hmr/README.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/README.md)。

## C1. Namespace plugin 混入 default export：DI 元数据消失，单测全绿仍不能启动

**历史证据。** 原始修复 [6d37b6c33d4d47035fb0de354f6d46eec517635e](https://github.com/deepseek-ai/deepseek-harness/commit/6d37b6c33d4d47035fb0de354f6d46eec517635e)；紧接着的 review 修正 [7c168fca34f88ca95aa06cc5e441fb24ec0b4350](https://github.com/deepseek-ai/deepseek-harness/commit/7c168fca34f88ca95aa06cc5e441fb24ec0b4350)。原始修复当时的文件路径是 `packages/acp/src/index.ts` 和 `packages/agent-loop/src/index.ts`，不是现在的分组目录。仓库 postmortem 报告 178 个 unit tests、100% line coverage 下，真实编辑器的 `session/new` / `session/load` 仍失败；这两个数字是上游事故记录，并非本次测试结果。

**文件 / 符号。** [vendor/loader/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/index.ts#L200-L208) `Loader.unwrapExports()`；[vendor/cordis/src/reflect.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/reflect.ts) context property getter / `ReflectService.get()`；[docs/postmortem/0001-acp-default-export-drops-inject.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/docs/postmortem/0001-acp-default-export-drops-inject.md)。

**根因。** 函数插件同时 named-export `inject/Config/apply` 又 `export default apply`。Loader 优先取 `.default`，于是 namespace 上的声明丢失，只剩裸函数。另一个独立问题是 optional persistence 不在 AgentLoop inject 中，从外部 fiber 经 shadow 调用时，`ctx.sessionPersistence` 的祖先链无法找到 sibling provider；root-context 测试则走 bypass。

**修复。** 删除函数插件 default export；optional service 用 strict `ctx.get('sessionPersistence')`。实际第一版修复曾用 `get(..., false)`，review 提交去掉 `false`，避免读取正在卸载的服务。review 同时修正“Agent 属于 factory fiber”的错误注释，并补充只卸载 ACP fiber 时 Agent 会被移除的断言，证明 traceable 调用把 effect 绑定到 caller。

**代价 / 残余风险。** export 形态成为运行时协议的一部分，TypeScript import 成功不代表 Loader 元数据正确；`ctx.get` 是可选读取而非依赖声明，不能替代 required inject 或建立清理依赖。捕获 service 对象也不自动保证其底层资源存活。

**测试。** 原始 diff 加入 keyless 真 stdio `session/new`、临时 cwd 下显式 tsconfig 以避免误跑 stale `lib/`；review 增加 ACP-only dispose。当前测试路径 [apps/cli/tests/profiles/acp/tests/acp.e2e.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/apps/cli/tests/profiles/acp/tests/acp.e2e.ts)，规则保留在 [packages/AGENTS.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/AGENTS.md)。此案例体现“真实模块 export → Loader → consumer 调用”的组合测试价值；手工 `ctx.plugin({ inject, apply })` 无法覆盖同一失败路径。

## C2. effect / child publication 的重入卸载：资源在 owner 看不见的窗口逃逸

**历史证据。** [c5b1a7941fa5b78c2992d8c7aac02909f1176116](https://github.com/deepseek-ai/deepseek-harness/commit/c5b1a7941fa5b78c2992d8c7aac02909f1176116)，已核对其 parent 中 `_execute()` 先于 wrapper 入 `_disposables`，以及当前修复位置；vendor ledger 第 6 项记录该 divergence。

**文件 / 符号。** [vendor/cordis/src/fiber.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L402-L560) `Fiber.effect()`、`runDisposable()`、`effectInertia`；[vendor/cordis/src/fiber.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L265-L319) child constructor / `emitPluginDisposed()`；[vendor/cordis/src/fiber.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L646-L696) `_reload()` / `_unload()`。

**根因。** effect setup 可同步重入 `restart/dispose`；若 wrapper 尚未登记，owner 的 unload snapshot 漏掉它。另一条路径中，外部先启动 async disposer、owner 再卸载，重复 public dispose 是 single-shot，owner 却还必须等待该 cleanup。child 在拥有 parent disposer 前发布 `internal/plugin`，observer 也可重入卸载；PENDING child 已可能持有 observer 注册的资源。

**修复。** setup 前登记 wrapper；setup barrier 让重入卸载等 setup 与 rollback；async cleanup 结束前 owner 仍可 join；内部 `effectInertia` 记录未完 cleanup，而 public disposer 保持 single-shot。UNLOADING 禁止新 effect，PENDING/LOADING 仍合法。child 先进入 runtime、赋好 parent-owned disposer，再发布；publication 后处理 loader 追加 inject；load 的首个异步 checkpoint 验证 epoch；teardown observer 按个隔离异常。

**曾尝试又回退的扩张。** [288a2bd6dcb13e8310eb31cbe65db9ae149bf436](https://github.com/deepseek-ai/deepseek-harness/commit/288a2bd6dcb13e8310eb31cbe65db9ae149bf436) 加入 `effectOwners` WeakMap，想让 composite 自动从别的 fiber 领走 disposer；[bff2d40dee9b29756685193ccc1b80ccfbdfd0b3](https://github.com/deepseek-ai/deepseek-harness/commit/bff2d40dee9b29756685193ccc1b80ccfbdfd0b3) 又删除这六行及跨 owner adoption 测试，改由 AgentLoop 在 scope 原 owner 上 compose teardown。当前 `collect()` 只从当前 fiber 的 `_disposables` 删除被收集 disposer。因此“yield 某 disposer”并不自动把任意别处独立注册的资源转移所有权；准确 owner 与 exact disposer identity 都有意义。两次实际 parent diff 均核验，未把曾存在的扩张计入 HEAD 保证。

**代价 / 残余风险。** 内部语义显著复杂于“收集一组函数”。重复调用 public disposer 不保证再次返回可等待的任务；owner 必须保留第一次任务或使用明确 join。`_unload()` 对 sibling cleanup 仍 `Promise.all`，并捕获/记录各失败，因此“fiber disposal settled”不保证每项清理成功，也不保证资源依赖顺序（见 C14）。单个 composite 的逆序串行链也有失败条件：前一个 disposer 同步 throw 或异步 reject，会阻断链上后续 disposer；需要继续释放的业务资源仍须由其 owner 显式使用 finally/错误聚合，不可仅凭 generator 结构推断“每项必执行”。

**测试。** [packages/extensions/tool-cordis/tests/cordis-lifecycle.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/extensions/tool-cordis/tests/cordis-lifecycle.spec.ts) 覆盖 setup 内 restart、同步失败后的 async rollback、cleanup 中晚注册被拒、PENDING/LOADING effect、publication throw、坏 teardown observer 不饿死 peers、父卸载等待未发布 child 且 child apply 不执行。这些受控 promise 测试比 sleep-based HMR smoke 更能锁定保证。

## C3. 发布 change 事件前未登记 undo：失败注册污染后续 prompt

**历史证据。** [2df41ee1d33afa0ae78c51175e4970a77aa76712](https://github.com/deepseek-ai/deepseek-harness/commit/2df41ee1d33afa0ae78c51175e4970a77aa76712)；后续抽取 shared scoped storage [8351cdbe65d51677d96360d415dcae322c72e755](https://github.com/deepseek-ai/deepseek-harness/commit/8351cdbe65d51677d96360d415dcae322c72e755)、迁移 prompt/tools [1d209932d6e13ffd2c592090c0a43ff9ecea7747](https://github.com/deepseek-ai/deepseek-harness/commit/1d209932d6e13ffd2c592090c0a43ff9ecea7747)。已核对原始 parent diff，不将后来抽象的出现误写成最初修复。

**文件 / 符号。** 原始 `SystemPrompt.section()/tools()`；当前 [packages/core/scope/src/store.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/src/store.ts) `ScopedLayers.effect()`；[packages/core/system-prompt/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/src/index.ts#L470-L570) `section/context/tools/variable()`。

**根因。** 旧代码先插入贡献，再 emit `system-prompt/change`，最后才 return disposer。任一 change listener 同步 throw，注册向调用方失败，撤销却从未交给框架，贡献留在 registry 并进入将来每次 prompt。

**修复。** 同步 generator effect 中先 `yield undo` 再通知；若通知失败，Cordis 已收集 rollback。当前 ScopedLayers 在 action 成功后先 yield undo；新建空 scope layer 的失败也回收。

**代价 / 残余风险。** 这是注册原子性，不是全局 event transaction。prompt change listener 仍可 veto 当前注册；rollback 本身也会发 change，调用方要考虑二次 observer 失败。与 LLM topology 的“提交后通知、observer 不能 veto”策略不同，不能把一种通知模型无差别复用到所有 registry。

**测试。** [packages/core/system-prompt/tests/system-prompt.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/tests/system-prompt.spec.ts) 中 `rolls back a section/tool provider/variable when a system-prompt/change listener throws (P1-1)`；测试刻意只让 observer 抛一次，以区分首次失败与 rollback 通知。HMR safety 另验证贡献 fiber dispose 后 prompt、tools、variables 确实移除。

## C4. Map 的 live iterator 穿越重载代次：同一次 assembly 读到新注册

**历史证据。** [0180cdecd05f13b021569dcd45c9c98feaff4a01](https://github.com/deepseek-ai/deepseek-harness/commit/0180cdecd05f13b021569dcd45c9c98feaff4a01)，实际修改 `NamedEntries/AnonymousEntries`，并添加 prompt/tools scoped regression。

**文件 / 符号。** [packages/core/scope/src/store.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/src/store.ts) `NamedEntries.insert()` / `AnonymousEntries.append()`；[packages/core/system-prompt/tests/scoped.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/tests/scoped.spec.ts)。

**根因。** JavaScript Map iterator 是 live 的。某 variable provider 在求值时撤销自己（最后一个 provider）并注册 replacement，旧 iterator 可能继续看到 replacement，造成一个 assembly 跨代次；只是保留“有 sibling section 的 scope layer”无法隔离该 table。

**修复。** 每次 insertion 的 undo 捕获当时的 Map；表被清空时换新 Map，旧 iterator 脱离后续代次。匿名 contribution 用 Symbol 独立 identity，值相同也可分别撤销。

**代价 / 残余风险。** 新 Map 带来小量 allocation。保证是“空表后的 generation 断开”，不是所有读取的全局 snapshot；同一非空 generation 仍保持 live iterator 语义。当前 tool-provider membership 在 assembly 前独立 snapshot，不能只依赖 Map 方案。

**测试。** [packages/core/scope/tests/store.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/tests/store.spec.ts)：`starts a fresh iterator generation after the table drains`；[packages/core/system-prompt/tests/scoped.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/tests/scoped.spec.ts)：`defers a scoped variable that replaces the last provider in its generation`，第一轮仅 first，第二轮 replacement；[packages/core/system-prompt/tests/system-prompt.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/tests/system-prompt.spec.ts) 另测 assembly 途中新增 tool provider 延到下一轮。

## C5. `!!js` 太早求值：依赖服务未激活，或 provider 替换后配置仍引用旧值

**历史证据。** [7e3a82eacc5ba8206a70ab187ddea882f8030f76](https://github.com/deepseek-ai/deepseek-harness/commit/7e3a82eacc5ba8206a70ab187ddea882f8030f76)；vendor ledger 第 15 项标注 port 自 cordiverse/cordis#41。该提交初版还有 `EntryConfigResolver` 的 Include 特例，随后 [c598989d0856316e29c143040e657e53114cca6a](https://github.com/deepseek-ai/deepseek-harness/commit/c598989d0856316e29c143040e657e53114cca6a) 删除不必要残留；当前使用 Group tree-carrier marker，不能照抄初版 hook 名称作为当前 API。

**文件 / 符号。** [vendor/cordis/src/fiber.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L641-L752) `_config/_resolveConfig/_reload/update`；[vendor/loader/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/index.ts#L104-L113) `internal/config` listener；[vendor/include/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/include/src/index.ts) `Include[EntryGroup.key]`；[packages/boot/app-boot/tests/user-patches.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/tests/user-patches.spec.ts)。

**根因。** entry 导入阶段就 interpolate/validate，服务依赖未满足时配置表达式已访问 context；提前解析还会冻结 provider 相关结果。Include 的 config 自身含 child rows/patches，递归求值会抢走 child 的 owner 与 inject 时机。

**修复。** 保存 raw `_config`，在 dependency-active 的 `_reload()` 才经 `internal/config` 与 schema 解析；provider 代次更换时重算；PENDING update 只保存 raw。只对 entry 根 fiber 做 Loader 解析；其程序化 child 保留调用者传入的 config identity；Group/Include 整体保持 literal，让 nested row 自己解析。HMR 搬运 raw config，而非旧 effective config。

**代价 / 残余风险。** 配置错误从导入时推迟到实际激活，需保留 row 诊断并显式 audit；表达式依赖必须声明 inject，否则没有生命周期保障。Include 自身 path 也保持 literal；`disabled: !!js` 是另一条 mount-decision 语义，不等于所有 metadata 都可插值。信任前提另需分开：当前 [evaluate](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/config/utils.ts#L3-L9) 使用 `new Function` 内的 `with(ctx) + eval(expr)`。据实现推论，`!!js` 是可执行宿主配置能力，不是沙箱表达式语言；延迟求值与声明 inject 修复生命周期时机，并不把不可信配置变成安全输入。

**测试。** [packages/boot/app-boot/tests/user-patches.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/tests/user-patches.spec.ts) 测 nested Include literal、等待注入、provider replacement 重新解析、坏 provider 导致 `fiber.await()` reject 后再恢复；app-boot/cmdline 与 built profile regression 补真实 composition。未运行。

## C6. “保留最后正确配置”曾扩张为全树事务，后来主动撤销

**历史证据。** 文件解析韧性 [a2f17d71ed796bf94d6d70384d21a800c3c48423](https://github.com/deepseek-ai/deepseek-harness/commit/a2f17d71ed796bf94d6d70384d21a800c3c48423)；可读取的事务实现 [195f7fa9af0ff33e75f44e767a23b8e1e8aaa200](https://github.com/deepseek-ai/deepseek-harness/commit/195f7fa9af0ff33e75f44e767a23b8e1e8aaa200)；撤销 [e07f41d5fd8ca172287fda0f923b4d1f69c592f3](https://github.com/deepseek-ai/deepseek-harness/commit/e07f41d5fd8ca172287fda0f923b4d1f69c592f3)；消费者适配 [2abb542a222032b1ad3c5abd7bb65ffffe15b8de](https://github.com/deepseek-ai/deepseek-harness/commit/2abb542a222032b1ad3c5abd7bb65ffffe15b8de)。撤销 commit message 列的五个历史 SHA 在本次完整可达 clone 中 `bad object`，未假装查看它们；上述实际 parent diff 可核对。author date、commit date、merge顺序不同，不能仅凭日期排序推断开发过程。

**文件 / 符号。** [vendor/include/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/include/src/index.ts#L213-L286) `read/refresh`；[vendor/loader/src/config/entry.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/config/entry.ts) `Entry.update()`；`EntryGroup.update()` / `EntryTree.await()`；[packages/boot/app-boot/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/src/index.ts) `recomposeProfile/auditStartupEntries()`；上游决策 [.agents/notes/implemented/simplification/2026-09-09-nontransactional-loader.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/.agents/notes/implemented/simplification/2026-09-09-nontransactional-loader.md)。

**根因。** 原始 Include 遇编辑器空文件/半写 YAML、非数组、patch refresh 漏应用，会误清空/破坏运行配置。进一步的全树回滚需让 Loader 同时负责 candidate imports、lifecycle settlement、原有 option identity、Include serialization，vendored diff 与跨层耦合膨胀。

**修复 / 取舍。** 当前保留“解析与 top-level array 验证通过才缓存 content/data”、只 ENOENT 走 initial、每次 reread 重做 patches。撤销 generic tree transaction，Entry eager 改 options，siblings 并发，失败不自动恢复。应用层等待、审计 import/activation/missing service 并报告，之后有效编辑可恢复。

**代价 / 残余风险。** 必须区分三种失败：①语法/文件形状错，旧树保留；②ACTIVE fiber schema reject，raw options 已更新但 effective config/旧服务可能保留；③新 plugin apply 失败，可能留下部分新树与 failed fiber。`await Loader.create/await` 仅说明相关 work settled，不能推断全部 ACTIVE。当前 Include warning 文案 “keeping the running tree” 比第三种真实保证更宽，不能直接当事务承诺。

**overlay 的另一项真实坑。** [f290a8b8513f82757f0348ac58a655e770ff94ff](https://github.com/deepseek-ai/deepseek-harness/commit/f290a8b8513f82757f0348ac58a655e770ff94ff) 在每次 insert 后补 `buildMap(insert)`：旧实现只在开头索引 base entries，导致后续 patch 无法修改前面刚插入的 row。[ce0aa90c1e1080fe3c85b9b91d02475b773c64ed](https://github.com/deepseek-ai/deepseek-harness/commit/ce0aa90c1e1080fe3c85b9b91d02475b773c64ed) 再把同一算法导出为 `applyEntryPatches()`，供 `--dump-config` 与真实挂载共用。当前有 patches 才 deep-clone，避免把旧覆盖烙进 cached parse；无 patches 只是新数组，entry 对象仍共享。patch 不能跨 Include boundary，no-match 会 warn/skip。回归 `lets a later patch configure or disable a row an earlier patch inserted` 直接覆盖“bundle 插入、后续 user patch 配置/禁用”的组合。

**应用层还有有限恢复。** 当前 `app-boot.recomposeProfile()` 在 `applying=false` 的阶段若 runtime mapping publication 被拒，会把预先移除 rows 按原位置放回，并恢复原先 running entries；`ResolutionRestartRequired` 可返回 `package-moved`。进入 Include update 前才设 `applying=true`。这是 pre-apply 准备/发布失败的局部恢复，不能推导 activation 后仍回滚旧 generation。代码见固定基线 [recomposeProfile finally](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/src/index.ts#L350-L435)。

**测试。** [packages/boot/app-boot/tests/config-reload.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/tests/config-reload.spec.ts) 的 last-good parse、patch 重放与 schema rejection：明确断言 `entry.options.config={value:'invalid'}`、`fiber.config={value:1}`、服务仍为 1，再改 2 恢复。[packages/boot/app-boot/tests/user-patches.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/tests/user-patches.spec.ts)/app-boot 审计失败与移除 entry 的语义。all-or-nothing 所需的 candidate-generation 与发布点，是独立于“YAML parse 容错”的另一项复杂度。

## C7. debounced config 写回：窗口关闭前 Promise 被丢弃，Windows rename 失败变未处理拒绝

**历史证据。** [3a518021f6f16bc5e4e7d5591ba4c6b9ca5f6796](https://github.com/deepseek-ai/deepseek-harness/commit/3a518021f6f16bc5e4e7d5591ba4c6b9ca5f6796) 加入队列、bounded rename retry 与 flush；[2abb542a222032b1ad3c5abd7bb65ffffe15b8de](https://github.com/deepseek-ai/deepseek-harness/commit/2abb542a222032b1ad3c5abd7bb65ffffe15b8de) 在撤销事务时明确保留 durable writes、初始化等待，并调整 teardown 前后双 drain。

**文件 / 符号。** [vendor/include/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/include/src/index.ts#L265-L339) `writeFile/flushWrite/_writeFile/stop`。

**根因。** 旧 timer 直接 `_writeFile(config)`，没保存或观察 Promise；Windows 暂时持有目标 handle 导致 EACCES/EBUSY/EPERM，可能丢 disabled 写回。child teardown 又会安排新 write，只在最后 flush 还可能掩盖之前的 terminal failure。

**修复。** 同一 Include 由 `writeQueue` 串行写临时文件与 rename；只对列举的瞬时错误有限线性退避；timer failure 被观察并记录；stop 在 child remove 前后都 flush，保留首次失败。缺失文件初始化 await 真实写入，再 forced parse 后 mount。

**代价 / 残余风险。** 最多十次 retry 的等待增加 shutdown 延迟；这是单实例写入排序与错误可见性，不是跨进程锁或 fsync 断电耐久保证。`Include.stop()` 可 rethrow，而普通 Cordis fiber teardown 有错误 containment，调用入口影响调用者能看到什么。

**测试。** [packages/host/directory-picker-auto/tests/loader-composition.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/host/directory-picker-auto/tests/loader-composition.spec.ts) 注入 transient 与 terminal rename failure；[packages/boot/app-boot/tests/config-reload.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/tests/config-reload.spec.ts) 测缺失文件 initial 真正落盘再激活。测试名/源码已读，未跑 Windows 实验。

## C8. PromiseLike Fiber wrapper 被当 lifecycle state 本体：consumer 永久 PENDING

**历史证据。** [d06e6b551968410944524d87967e7b5514bfc517](https://github.com/deepseek-ai/deepseek-harness/commit/d06e6b551968410944524d87967e7b5514bfc517) 的一行实修：`registry.plugin(...).ctx.fiber` 替代直接保存返回对象；vendor ledger 第 20 项。

**文件 / 符号。** [vendor/cordis/src/registry.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/registry.ts#L316-L336) `RegistryService.plugin()` 返回 `Object.create(fiber)` 加 `.then`；[vendor/loader/src/config/entry.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/config/entry.ts#L223-L237) `Entry._init()`；[packages/boot/hmr/tests/modules.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/tests/modules.spec.ts)。

**根因。** 返回值像 fiber 且可 await，却是 prototype wrapper。Entry 在 wrapper 上调用 update，某些字段赋值变成 wrapper own state；service notify 仍修改 registry 中原 fiber，两个 lifecycle 状态分叉。provider 与 consumer 同时改配置尤其容易把 consumer 留在 PENDING。

**修复。** Loader 和 DSH HMR 新 mount 都取 `result.ctx.fiber`，保证更新、注入通知、entry 指向同一个状态 owner。

**代价 / 残余风险。** API 类型表面相近，runtime identity 不同；“可以调用同样方法”并不保证 mutating receiver 等价。其他直接存 raw wrapper 的代码仍需根据是否修改状态审查，不能声称这一行消除了所有 thenable/identity 风险。

**测试。** [packages/boot/hmr/tests/modules.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/tests/modules.spec.ts) `reactivates a source-replaced consumer after provider and consumer configuration changes`：先源码替换 consumer，再 Promise.all 同改 provider revision/consumer value，断言得到 `updated:2`；[apps/cli/tests/built-bin.e2e.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/apps/cli/tests/built-bin.e2e.ts) 有 built profile reload regression。

## C9. HMR 的“ready”与 Node 私有 loader 版本判断都不是表面条件

**历史证据。** watcher canonicalization [702e2d024a0f6957c785b6f597a28ee53da458aa](https://github.com/deepseek-ai/deepseek-harness/commit/702e2d024a0f6957c785b6f597a28ee53da458aa)、等待 readiness [455e6ec583d3bdbc5deebf229af5e0b7b488348e](https://github.com/deepseek-ai/deepseek-harness/commit/455e6ec583d3bdbc5deebf229af5e0b7b488348e)；Node internal 判别修复 [675efe73f2d83202eccf145f8d9da14905c526d3](https://github.com/deepseek-ai/deepseek-harness/commit/675efe73f2d83202eccf145f8d9da14905c526d3)；连续 config 写丢失 [b77c19c376275cea7e7a2e9f2d41b9cc6850c028](https://github.com/deepseek-ai/deepseek-harness/commit/b77c19c376275cea7e7a2e9f2d41b9cc6850c028)；close 后 straggler error containment [14e9bf61cb31189e60e9403c3755f9b53df72a1f](https://github.com/deepseek-ai/deepseek-harness/commit/14e9bf61cb31189e60e9403c3755f9b53df72a1f)。

**文件 / 符号。** [vendor/loader/src/internal.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/internal.ts) `ModuleLoader.fromInternal()`；[packages/boot/hmr/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/src/index.ts) `canonicalPath/Service.init/runExclusive`；[packages/boot/hmr/src/watch-config.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/src/watch-config.ts) `watchConfig()`。

**根因。** watcher 构造后立刻宣称 ready，模块分类和 listener 尚未装好；Windows short path、symlink 与 Node module cache key 拼写不同会漏匹配。另一条 bug 按 Node major>=24 推断 v2，但 24.0–24.11.1 仍是 v1，`resolveSync` 参数顺序不同且两者 arity 都为 2。config watcher 自己的 dirty loop 还不能修复 Chokidar 50ms throttle 丢掉的原始事件；close 也不意味着之前安排的 write-settle poll 不再发 error。

**修复。** 先分类/装监听再等 ready；使用与 Node 匹配的 realpath spelling；检测 `getOrCreateModuleJob` vs `getModuleJobForImport` 的实际 API shape，未知则不猜。exact-path watch 默认 `awaitWriteFinish: true`，dirty loop 串行消费；close 后保留 error observer、已 disposed 的 late errors 不再传播。

**代价 / 残余风险。** exact config 默认约 2 秒写稳定窗口，响应速度换事件可靠性；关闭该选项仍可能漏连续编辑。依赖 Node 私有 API 就必须做版本矩阵、未知形状降级；不能把 TypeScript 编译通过当运行时兼容证据。

**测试。** [packages/boot/hmr/tests/watch-config.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/tests/watch-config.spec.ts) 原生/受控 watcher、missing parents、连续写；[packages/boot/hmr/tests/coordination.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/tests/coordination.spec.ts) 串行、失败后 queue 可继续、自身事务中 dispose 不自等待、late error；Node compat 矩阵包含曾误判的 24.9（本次只审源码/配置，未运行矩阵）。

## C10. manifest 改了以后，名称不再标识“当前已加载的那一份模块”

**历史证据。** [b1c5f861b6644b9fe61bc703ac89ece473728a89](https://github.com/deepseek-ai/deepseek-harness/commit/b1c5f861b6644b9fe61bc703ac89ece473728a89)；近期 profile package replacement [879ad372ac96e688d788737d41b3f76d16276878](https://github.com/deepseek-ai/deepseek-harness/commit/879ad372ac96e688d788737d41b3f76d16276878)。前者 parent diff 为 Entry 增加 `moduleNamespace`，后者不是简单重用 source HMR，而是增加磁盘文件比较和 replacement plan。

**文件 / 符号。** [vendor/loader/src/config/entry.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/config/entry.ts) `moduleNamespace`；[packages/boot/hmr/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/src/index.ts) `EntryNamespaces/ReloadModules/partialReload/reconcileProfile/stopPlanned`；[packages/boot/hmr/src/module-files.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/src/module-files.ts)。

**根因。** package exports/main 改变后，用 name 重新 resolve 找到新入口，实际正在运行的旧入口却没有被定位；同一个 callback 可能由多个 re-export namespace 导入，重复替换会增加实例，或 runtime split 后把错误实现赋给 entry。installed/linked package 原地升级也不会自然使旧模块 cache 失效。

**修复。** Entry 保存 normalization 前的真实 import namespace，HMR 以 namespace 对应 ModuleJob URL，而非重解 name；每个 runtime 记录多个 namespace，每个 entry 按自己的 namespace 得到 replacement，成功后更新包括 disabled entry 的记录。无 Loader entry 的 shared runtime split 不猜，报 ambiguity 并尝试恢复。profile reconciliation 另按 inode/size/mtime 比较 profile/linked 文件，跟踪 ESM 与 CJS importers，保留 host/unmanaged plugin 并报告 restart reason。

**代价 / 残余风险。** import namespace、runtime callback、fiber、entry id 是四类 identity；加上 ESM/CJS 两种 cache，复杂度不可用“清缓存重导入”概括。top-level 模块 side effect 不属于 ctx.effect，恢复 cache 不等于撤销其外部效果。无法遍历的 host/unmanaged code 明确留待 restart。

**测试。** [packages/boot/hmr/tests/package-manifest-dispatch.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/tests/package-manifest-dispatch.spec.ts) 覆盖 repeated reload、HMR 自身重建、disabled/uninitialized entries、同名两个 active namespace、default/named re-export 共 runtime、不倍增、split ambiguity 恢复；[packages/boot/hmr/tests/package-reload.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/tests/package-reload.spec.ts) 测 in-place/linked upgrade、failed import 修复、缺依赖后安装、原路径重装、host modules remain pending。

### 当前必须分开的三种 reload 承诺

| 入口 | 当前失败策略 | 不能声称 |
| --- | --- | --- |
| Include / Loader 配置更新 | parse 错保留旧内容；运行树 mutation eager；app-boot audit | 整树事务回滚 |
| `Hmr.partialReload()` 源码 replacement | 备份 caches，预 import，等旧 fiber 卸载；新 activation 失败时尽力卸载 replacements、重挂旧实现 | 外部副作用事务、必定恢复成功 |
| `Hmr.reconcileProfile()` 包文件升级 | evict changed modules，不保留用于该流程的 rollback backup；旧插件停掉，Loader 用当前文件和新配置 mount；失败显式报告，下次重试 | 失败自动恢复旧包代码 |

证据：source flow [packages/boot/hmr/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/src/index.ts#L580-L747)；profile flow [packages/boot/hmr/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/src/index.ts#L874-L995)。C6 的非事务决策与这里的局部恢复并不矛盾。

## C11. volatile config：避免 remount 是跨 schema、comparison、identity 的协议

**历史证据。** [3f7016a4226777b2898eb1919f1527ab9915bbcd](https://github.com/deepseek-ai/deepseek-harness/commit/3f7016a4226777b2898eb1919f1527ab9915bbcd) 是一个包含实现和广泛 regression 的合并后 commit。只能确定该 commit 引入这些内容，不能从其大量测试臆造中间开发 chronology。vendor ledger 第 22 项逐项列 divergence。

**文件 / 符号。** [vendor/loader/src/config/diff.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/config/diff.ts) `equalExceptVolatile`；[vendor/loader/src/config/entry.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/config/entry.ts) `Entry.update/_commitVolatile`；[vendor/cosmokit/src/volatile.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cosmokit/src/volatile.ts)；[vendor/schemastery/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/schemastery/src/index.ts)。

**根因 / 需求。** 运行中修改某些参数若走普通 config restart，会释放工具/provider state；简单 deepEqual 忽略所有差异又会吞掉 ordinary change。schema default、parent expression、opaque object、cycle、sparse array 等让“只变了一个 volatile 字段”不止是删除该 key 后比较。

**修复。** schema 显式 `.volatile()`，输出稳定只读 ref；纯 raw comparison 先用 schema metadata 略过固定 volatile 路径，不执行 hooks。仅 active fiber、上下文未变、仅 config change 才尝试原位更新；重新运行 owning config hook 与 validation，ordinary effective 值若变仍 remount；全部 reference commit 后发 instance-local `loader/volatile-update`。无效候选保留当前 live refs，但 raw config 留待下次激活。

**代价 / 残余风险。** 同时改 Cosmokit、Schemastery、Cordis type、Loader，维护成本比一个 mutable config object 大。volatile-only 跳过普通 custom-update hook，是必须告知插件作者的语义；`get()` 必须在使用点读取，提前缓存值仍旧。配置保存为无效 raw、当前继续用旧 refs 是有意分离，UI/诊断应显示 pending/failed，不能误说已生效。

**测试。** [scripts/loader-volatile-update.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/scripts/loader-volatile-update.spec.ts) 测原位 commit 全量后一次事件、invalid/mixed update、pending/provider replacement、real YAML、Group/Include、config hook、ordinary expression 改动 fallback、scope receiver；[scripts/loader-config-diff.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/scripts/loader-config-diff.spec.ts) 测 strict raw/default/cycle/sparse arrays/prototype-property key；[packages/boot/hmr/tests/modules.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/tests/modules.spec.ts) 测 code HMR 创建新 references 而非复用旧代次。

## C12. adapter registration 的 empty 和 disposed 是不同状态，route 替换要有单一提交点

**历史证据。** 原位 atomic route replacement [54f95d7669af550c7c8f986bca223b908a7f1ef6](https://github.com/deepseek-ai/deepseek-harness/commit/54f95d7669af550c7c8f986bca223b908a7f1ef6)；dispose 后禁止 replace [54c60f40791ea798c1b214735e601ce36d9128f2](https://github.com/deepseek-ai/deepseek-harness/commit/54c60f40791ea798c1b214735e601ce36d9128f2)；topology 事件及目录 [4989494e75733f3c30c6bcbdb2ddbc233e4b985c](https://github.com/deepseek-ai/deepseek-harness/commit/4989494e75733f3c30c6bcbdb2ddbc233e4b985c)。这些提交已检查实际父差异，按机制而非相近日期理解。

**文件 / 符号。** [packages/llm/llm/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/src/index.ts#L365-L477) `registerAdapter/prepareRoutes/commitRoutes/emitAdaptersUpdated`。

**根因。** settings 更新若先 dispose 再 register，路由有空窗且候选冲突会丢旧路由。新增 replace 后，旧 handle 在 disposer 已执行后仍可 replace，重新插入无 owner 的“幽灵路由”。`owned.size===0` 无法判定，因为 `replace([])` 代表合法 dormant registration。

**修复。** validate/prepare 全候选后同步交换 owned routes；独立 `released` 标志，dispose 后 replace 抛 `REGISTRATION_DISPOSED`。topology 在提交后发，一次替换一个事件，不发布中间空 registry；同步/异步 observer 逐个 containment，坏 observer 不能 veto 已提交注册或阻塞后续 listener。

**代价 / 残余风险。** route set 原子不等于整次模型调用自动迁移；当前 prepareCall 另绑定一次 adapter registration/retry policy generation，已有请求继续用绑定代次。该绑定也不是外部网络资源 retain 协议，adapter 底层资源的撤销仍需另行设计。LLM “通知不可 veto”与 prompt “异常回滚注册”不同，必须明确各事件模式。

**测试。** [packages/llm/llm/tests/service.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/tests/service.spec.ts)：dispose 后 replace 拒绝、live empty set 可重填、候选冲突不改 registry、owning fiber disposal 移除 adapter、prepared generation 在 route replacement 后保持；[packages/llm/llm/tests/topology.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/tests/topology.spec.ts)：一个事件读到最终 registry、throw/reject listener 不饿死 peers、directory replace 原子。

## C13. logger disposer 捕获可变计数器：删掉后来注册的 exporter

**历史证据。** [ac2f890291a0c1f5b8bc785fca2ae39005343819](https://github.com/deepseek-ai/deepseek-harness/commit/ac2f890291a0c1f5b8bc785fca2ae39005343819)；vendor ledger 第 21 项；一处小 diff 直接揭示错误，不需要猜测复杂 concurrency。

**文件 / 符号。** [vendor/cordis/src/logger.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/logger.ts#L232-L240) `LoggerService.exporter()`。

**根因。** 注册 `set(++this._snExporter, exporter)`，disposer 却延后 `delete(this._snExporter)`；当后续 console/telemetry exporter 已注册，先卸载 startup collector 会删掉最新那个，而自己的记录泄漏。

**修复。** 注册时保存 `const id = ++this._snExporter`，cleanup 捕获 id。它与 C4 named/anonymous store、C8 fiber、C10 namespace 都说明：精确 registration identity 必须在注册时固定。

**代价 / 残余风险。** 代价很小；仍需明确 exporter 异常策略与所有权。修复对象是注销 identity，不是“logger 所有故障已经解决”。

**测试。** [packages/boot/app-boot/tests/app-boot.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/tests/app-boot.spec.ts) startup collector cleanup；[packages/session/session-telemetry-otel/tests/loader-composition.e2e.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-telemetry-otel/tests/loader-composition.e2e.ts) disabled-feedback output。应断言旧 exporter 消失、新 exporter 保留，而非只验 count 下降。

## C14. 尚未闭合的 provider-cleanup 保证：等待最终 disposal 不代表资源中途仍可用

**历史证据。** 已落地的 JSONL 局部修复 [4d9047be2d03710e3e4cfce576bc397389c4be67](https://github.com/deepseek-ai/deepseek-harness/commit/4d9047be2d03710e3e4cfce576bc397389c4be67)；公开 audit 文档提交 [2075717e2f48f9950f4922b9bc8502c7bae31c79](https://github.com/deepseek-ai/deepseek-harness/commit/2075717e2f48f9950f4922b9bc8502c7bae31c79)、review 修订 [59aec39e45f52dea9d50e09e77fc52994bb0ebd8](https://github.com/deepseek-ai/deepseek-harness/commit/59aec39e45f52dea9d50e09e77fc52994bb0ebd8)、证据对齐 [5e9f1340d306bd8bd2b23a0a392c74bf18999ac3](https://github.com/deepseek-ai/deepseek-harness/commit/5e9f1340d306bd8bd2b23a0a392c74bf18999ac3)。该文档在 HEAD 位于 proposed，明确“note/skill 不修复 runtime”；不能把 audit 结论作为已实现特性。

**文件 / 符号。** [vendor/cordis/src/fiber.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L646-L696) `Fiber._unload()`；[vendor/cordis/src/reflect.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/reflect.ts#L277-L304) `ReflectService.provide()`；[packages/storage/storage-domain/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/storage/storage-domain/src/index.ts#L217-L236) `apply()` / `DomainFacility.closeAll()`；[packages/session/session-persistence-jsonl/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-persistence-jsonl/src/index.ts#L1815-L1837) `apply()`；[packages/session/session-persistence-jsonl/src/storage.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-persistence-jsonl/src/storage.ts#L526-L570) `JsonlBackendTracker.install()`；[.agents/notes/proposed/architecture/2026-10-09-cordis-cleanup-dependency-lifetimes.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/.agents/notes/proposed/architecture/2026-10-09-cordis-cleanup-dependency-lifetimes.md)。

**静态核验的机制。** DSH `_unload` 同时开始 sibling effects。service withdrawal 的 disposer 会删除服务、通知并等待依赖，但同一个 provider 的另一个 effect 可以已经 `closeAll()`。当前 storage-domain 正是独立注册 facility close effect 与 `provide('storageDomain')`；因此“我 inject 了 provider”不能推导“我的 async disposer 最后一次写入前 provider 不会关闭”。这个窗口由代码结构支持；Schedule 重启后是否具体重复投递需要完整场景复现，本报告未运行。

**实际部分修复。** JSONL 原先 service 与 live routing 关闭属于同一 fiber 的 siblings；10月9日改成 namespace plugin 外壳，同步 generator 收集 `tracker.install(ctx)` 后再 `service.dispose`，逆序清理确保 provider-triggered consumer unload 结束，才移除 routing/关 handles。不能用 async generator 机械替换：Cordis disposer 是 thenable，异步 yield 的 await assimilation 会改变收集 identity。这个修复还改变 export API，存在正式 upgrade guide。

**仍然残留。** 当前 JSONL 文档与代码明确排除 concurrent root disposal 的排序保证。root 并发卸载可先使 consumer 从 registry 消失，provider withdrawal 再扫描不到；routing 可能在最后事件产生前撤销。公开 audit 对 authorization、SSH、Windows temporary ACL 也列同类机制，部分有上游 controlled experiment，但本次只独立追踪 storage-domain 与 JSONL，不把其他实验写成自己复现。

**测试与证据边界。** [packages/session/session-persistence-jsonl/tests/teardown-loader.e2e.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-persistence-jsonl/tests/teardown-loader.e2e.ts) 用真实 Loader+YAML、受控 consumer cleanup promise、实际临时 JSONL 文件；断言 provider disposal 暂停时三类 listener 仍存在、最后 `turn/end` 与 live snapshot 完全一致、最终 listeners/lease 释放、可重开。测试卸载的是 provider fiber，不能推出全 root shutdown。`snapshots/session/persistence-provider-unload/` 锁定相应记录输出。root 场景与 cleanup failure 的 exact suffix restore 仍是待补验收。

**对照 upstream。** 此前独立 Cordis 基线 [9aa1415af032f9a8f48253e7138a518da0dc7ed0](https://github.com/cordiverse/cordis/commit/9aa1415af032f9a8f48253e7138a518da0dc7ed0) 的 [Fiber._unload](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L444-L468) 在启动自身 effects 前循环等待全部 provisions 的 dependents 清空，consumer 完成时再 release provider。这一 stronger substrate 不在 DSH vendored 版本中。该 upstream HEAD 提交标题是 unrelated refactor，不能当作屏障的引入 commit。补齐 upstream 完整历史后，`git log -S 'impl.dependents.size'` 定位到真正引入的 [9cad5e8e03ac718c2033ed0f17a744735daac152，2026-10-14，fix(core): dispose providers after their dependents (#196)](https://github.com/cordiverse/cordis/commit/9cad5e8e03ac718c2033ed0f17a744735daac152)。实际 parent diff 同时加入 `Impl.uid/dependents`、fiber `committed/provisions`，将 service instance identity 与 provider fiber uid 分离，并在撤销 binding 后等待其已登记 dependents，而非事后扫描 registry。其 [service-dispose.spec.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts) 覆盖 consumer 已离开 registry、传递依赖、final event 前 listeners 保留、cleanup error 后释放、无关 providers 仍并发、旧 binding 不等待下一代 load。此处只建立版本差异和真实修复历史，未把 upstream 测试视为 DSH 的验证。

**代价 / 架构选择。** 局部 composite 能表达真实资源依赖，避免全局串行 cleanup 的潜在死锁；代价是每个 provider/consumer 必须拥有“停止新工作 → 等已接工作与最终发布 → 资源 drain/release”的明确链。服务依赖拓扑、effect owner 树、数据生产/持久化生命周期，三张图应分别检查。

## 可借鉴的工程点、代价与适用前提

本节归纳被上述代码与失败历史支撑的工程属性，不对 Solaris 的未定需求作组织选择或实施优先级排序。

| 工程点 | 已观察到的收益 | 代价 / 适用前提 |
| --- | --- | --- |
| 精确 registration disposer | 可以删除本次注册，避免误删后继 exporter、留下旧 prompt/provider | 需保留 identity；wrapper/thenable/异步 yield 会影响 ownership composition |
| active-empty 与 released 分离 | dormant provider 可恢复，已撤销句柄不能制造无 owner 路由 | 句柄成为有状态协议，所有更新入口要遵守 |
| 分开准备与单点 commit | route 候选冲突不损坏旧集合，observer 读取最终状态 | 只覆盖内存 registry；外部副作用和在途请求不自动事务化 |
| 通知模式明确 | prompt 注册可 rollback；LLM topology observers 不 veto 已提交状态 | 两种策略不可混用，需要事件级契约与异常测试 |
| raw/effective config 分离 | 表达式延迟解析、provider 替换后重算、无效候选可保留诊断 | 数据可能已保存但运行值仍旧；消费者必须显示/审计生效状态 |
| assembly / request 代次固定 | 同轮输入不混入中途重载的新贡献，准备后的请求使用一致 adapter | 更新可能延后到下一次请求；资源存活另需 retain/cleanup 保证 |
| 真实 Loader 与受控时序测试 | 暴露 export、路径、scope、生命周期窗口，而非仅覆盖函数行 | fixture 与 source/built 双路径成本较高；局部通过不能替代完整场景 |
| provider-wide 依赖屏障或明确 owner-local composition | 消费者 final use 前保留资源，上游可保持无关 provider 并发 | 生命周期图与真实资源依赖需一致；误建依赖可能死锁/拉长 shutdown |
| Node internal ESM/CJS HMR | 不重启应用替换可管理插件、响应 linked/in-place package 更新 | 私有 API 版本矩阵、namespace/callback identity、多层 cache、不可替换 host graph |
| 泛型 volatile schema | 指定字段原位更新而保留长寿命实例 | 横跨四个 vendored 库，strict diff/default/expression/cycle 语义复杂；适合明确需要此能力的配置面 |
| generic tree transaction | 历史版本曾以 candidate/rollback 保留旧 generation | 维护 Loader 生命周期与 serialization 差异大，DSH 后来撤销；其收益须与恢复义务一起评估 |

## 复核方法与限制

本次使用 `git log -- <path>`、`git log -S <symbol> -- <path>`、`git diff <commit>^ <commit>`、`git show` 和逐文件静态阅读。所有正文 commit 链接使用完整 SHA；当前文件链接固定 HEAD。未运行第三方代码，也未把上游提交说明中的“验证通过”当作本次验证。

`vendor/README.md` 是 patch 索引，存在 patch 合并、回滚、路径移动，不能仅按条目编号生成时间线。若一项现状跨多个 commit，本文同时区分早期修复和当前实现；squashed feature commit 只证明该公开快照的一次引入，不重建无法观察的开发过程。公开 proposed audit 是风险证据入口，已实现代码和测试才决定本基线实际保证。
