# Cordis 上游：Loader、Include、配置与 HMR 的实现及失败历史

## 研究基线与证据边界

- 上游仓库：`https://github.com/cordiverse/cordis`，固定在完整 SHA [`9aa1415af032f9a8f48253e7138a518da0dc7ed0`](https://github.com/cordiverse/cordis/commit/9aa1415af032f9a8f48253e7138a518da0dc7ed0)，提交日期 2026-10-14。分析使用本地完整可达历史；没有 fetch、安装依赖、运行仓库代码或修改上游。
- 对照 DSH：`deepseek-ai/deepseek-harness` 固定在 `571902028a75c64c1d767f4ae5fd099485f0ddf0`。其 vendored 基线、后续补丁和 `packages/boot/hmr` 都与本页 upstream HEAD 不同。参见 [DSH 生命周期与热重载研究](../deepseek-harness/cordis-lifecycle-and-reload.md)。
- “回归覆盖”表示实际读到测试源码及断言，不表示本次执行通过。凡由现态代码推演、尚无相应上游回归的边界，单独标为静态推断。历史依据实际 parent diff，不把 commit 标题、README 或 DSH patch ledger 单独当成实现证据。
- 本页客观记录设计收益、代价和局限，不给 Solaris 选择方案或排序实施优先级。core 的依赖与清理保证由同目录的核心专题研究处理。

## 结论先行

1. Loader、Group、Include、HMR 是四层不同能力：内存运行树、同一树中的分组、文件及 overlay 所有权、模块代次替换。`Include extends EntryTree`，但 `Group extends EntryGroup`；把两种嵌套都当目录树会误解 id、写回与重载边界。
2. 配置更新至少包含 raw source、解析后的参数、运行 fiber、磁盘文件四个状态。当前上游明确保留 raw config，激活时再求值；Include 用 journal 合并文件与运行时编辑，但没有整棵插件树的事务提交或失败恢复。
3. 上游 HMR 在 2026-09-05 主动撤掉卸载之后的通用 rollback：先 re-import 并检查插件形态，失败还原 cache 且保留旧实例；然后删除旧 runtime、按 fiber 等待旧 cleanup，再并发创建新实例。新插件 apply 失败则保留 failed 状态，等下一次修改，不恢复旧插件。
4. 源码 HMR 依赖 Node 私有 ESM loader；包公开导出了这些 TypeScript 接口，不会让对应 Node API 变成稳定公共 API。没有 internals 时，正常 import 与配置文件 watch 仍可用，源码替换关闭。
5. 可借鉴的工程点包括：mutation-time delta、三方冲突规则、patch owner routing、先验证再破坏旧实例、per-fiber drain、等待后重新检查活状态、真实模块/文件回归。每一点都有明确适用边界，不能合并成“可任意热更新且自动回滚”。

## 1. 实际包、导出与执行入口

### 1.1 源码导出面，不等于 README 名称列表

| 包（此基线版本） | 从包根可见的主要导出 | 实际职责与边界 |
| --- | --- | --- |
| `@cordisjs/plugin-loader` `1.0.0-rc.8` | default/named `Loader`；`Entry/EntryOptions`、`EntryGroup/Group`、`EntryTree/EntryChange`、`Realm/LocalRealm/GlobalRealm`；`evaluate/interpolate/isJsExpr/JsExpr`；`ModuleLoader` 及 Node internals 类型 | `Loader` 不是普通 `Service` 子类，而是 `EntryTree`，通过 `ctx.reflect.provide('loader', this, check)` 发布。root tree 只在内存，`commit()` 无持久化动作。 |
| `@cordisjs/plugin-include` `1.1.1` | default/named `Include`、`ConfigFileError`；合并命名空间中的 `Include.Config` 类型 | 支持 `.json/.yaml/.yml`；持有文件 cache、journal、patch routing、refresh/flush。当前根入口没有再导出 `PatchOptions`、`applyPatches` 或 YAML `schema`。 |
| `@cordisjs/plugin-group` `1.0.0` | default `Group` | 整个入口只有三行，重新导出 loader 内的 `Group` 实现；并非另一套组管理器。 |
| `@cordisjs/plugin-hmr` `1.1.1` | default `Hmr`、`WatchCallback` 类型；`Hmr.Config` schema/类型 | `@Inject('loader')` 和 `@Inject('timer')`。`baseDir`、`watch()`、`getLinked()` 可访问；`partialReload/analyzeChanges/_resolve` 是源码的 private 实现，不是包宣告的调用入口。 |

来源：[Loader exports/provider](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/index.ts#L1-L95)、[Include](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/index.ts#L1-L108)、[Group wrapper](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/group/src/index.ts)、[HMR](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/src/index.ts#L15-L116)。版本与产物入口分别见四个包的 `package.json`。

需要分开四种“公开”：

- **包导出面**：loader 的 `index.ts` 确实 `export * from './internal.ts'`，所以应用能引用 `ModuleLoader`；这只是 Cordis 包的可见性。
- **常规消费入口**：四包均为 ESM；loader 的 exports map 将根指向 `lib/index.js` 与 `lib/index.d.ts`，include/group/hmr 通过 main/typings 指向 `lib`。没有由这些声明推导出的双 ESM/CJS 发布保证。
- **源码 deep import**：loader/core 声明 `./src/*` exports，却在 `files` 中仅列 `lib`（core 另有 `bin.js`）。本次未检查 npm tarball，不能保证已发布包的源码 deep import 可用；DSH 特意增加发布 src 的补丁也不能视作 upstream 已做。
- **Node 稳定性**：`internal/modules/esm/loader`、ModuleJob、loadCache 都是 Node 内部结构。对它们的包装/导出不等于 Node 为其提供稳定契约。`createRequire`、URL 转换、普通 `import()` 是另一个层次。

来源：[loader manifest](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/package.json#L1-L23)、[core manifest](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/package.json#L1-L21)、[内部接口定义](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/internal.ts#L19-L94)。

### 1.2 一次正常启动的真实路径

`packages/core/bin.js` 只做：创建 `Context` → `ctx.baseUrl = cwd 的 file URL` → 安装 Loader → 创建 Include entry，path 为 `./cordis.yml`。没有本页可观察的 daemon/supervisor 实现。HMR 遇到 external module 调用 `loader.exit()`，而当前 `Loader.exit()` 是空方法；因此不能仅从 HMR 注释写“核心文件改变会自动重启进程”。宿主必须提供实际 exit/restart 行为，当前这个 bin 没有覆盖它。

来源：[bin.js L7-L16](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/bin.js#L7-L16)、[Loader.exit L179-L180](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/index.ts#L179-L180)、[HMR external dispatch L144-L174](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/src/index.ts#L144-L174)。

### 1.3 tree、group、fiber、module 各有不同 identity

- `EntryTree.store` 按本树 id 保存 entry；Group 共享所在 tree 的 store，嵌套 Group 的子 entry 不因分组名自动增加 id 层级。
- Include 创建另一个 EntryTree，`Entry.id` 才把父树 entry id 与本树 id 用 `:` 连接；`tree.resolve()` 沿 `subtree` 解析。
- `Entry` 保存 options、parent、fiber、subgroup/subtree；`EntryTree.entries()` 遍历自身 store 并递归 subtree。
- 一个插件 runtime 可以有多个 fiber，各自拥有不同 config；registry 最终以函数/对象 `.apply` 的函数 identity 为 key。
- HMR 从配置的 `(baseUrl, name)` 解析到 ModuleJob，unwrap 模块 namespace 得到 plugin，再找到 runtime；这不是简单用 entry id 直接对应模块。

来源：[Entry.id](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/entry.ts#L34-L62)、[EntryTree traversal/resolve](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/tree.ts#L24-L95)、[Group](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/group.ts#L5-L27)、[registry key](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L125-L170)。

## 2. 历史起点与职责拆分

以下提交只用于建立有证据的阶段；没有独立 regression 的早期重构不虚构事故或测试。

| 提交 | 实际变化 | 今天不能继承的旧假设 |
| --- | --- | --- |
| [`413a99911429a9508fc59bbcef0e9bf8727366c4`](https://github.com/cordiverse/cordis/commit/413a99911429a9508fc59bbcef0e9bf8727366c4)，2024-02-04 | 新增 cli/loader/hmr，初始 loader 测试文件还是空文件 | package 存在不等于早期行为已有完整测试 |
| [`0fb99bd4812c94711ea46b06f21754faa56851e6`](https://github.com/cordiverse/cordis/commit/0fb99bd4812c94711ea46b06f21754faa56851e6)，2024-05-12 | 将 Node internal loader 接口移入 loader；import 可按 config 文件 URL 为 parent | HMR 的私有 API 依赖并非最近引入 |
| [`28c5bfcee6d2eafa3fad2485d2c681a2bd54a13a`](https://github.com/cordiverse/cordis/commit/28c5bfcee6d2eafa3fad2485d2c681a2bd54a13a)，2024-05-29 | 实验性包装 `Module['_load']`，CJS require 命中已有 ESM cache 时返回 namespace | 该 monkey patch 不在当前 Loader 实现；不能称当前 loader 自动 CJS/ESM 去重 |
| [`d5f17865a38568ae9f63d81bdea607860f3b60b3`](https://github.com/cordiverse/cordis/commit/d5f17865a38568ae9f63d81bdea607860f3b60b3)，2024-11-02 | 包迁移 pure ESM，去掉旧双入口结构 | 历史 require 入口不构成当前公开 API |
| [`c16111d442535ea33860b320ba30838925840303`](https://github.com/cordiverse/cordis/commit/c16111d442535ea33860b320ba30838925840303)，2025-06-05 | Node-specific 逻辑移出 loader 到当时承载 CLI 的 `packages/cordis/src/worker` | 当前 loader.exit 空实现与职责拆分相符，不应按旧 CLI 能力说明 |
| [`a20ca9732306bd8d7e45504123485e2879199087`](https://github.com/cordiverse/cordis/commit/a20ca9732306bd8d7e45504123485e2879199087)，2026-03-25 | Group/Include 从内置插件拆成包 | 名称改变伴随装配边界改变 |
| [`81bdd0ef638bfba86186c22c9c361f7cb85b637a`](https://github.com/cordiverse/cordis/commit/81bdd0ef638bfba86186c22c9c361f7cb85b637a) 与 [`8df40cb6565f3ccc42eef6a7bee44547e460691e`](https://github.com/cordiverse/cordis/commit/8df40cb6565f3ccc42eef6a7bee44547e460691e)，2026-03-28 | Loader 从 ImportTree 改为 EntryTree；文件管理逐步移至 Include；root write 变 no-op | 安装 Loader 不会自行搜寻或持久化配置文件 |

### L1. Group/Include 分工与 baseUrl 的继承错误

**失败条件。** 早期 Include 强依赖 `ctx.fiber.entry`，在代码里直接安装 Include 会访问空 entry。随后使用 cwd fallback，但仍从 parent entry tree 计算路径，会忽略调用 context 另外设置的 baseUrl。

**真实修复。** [`b73c75ce07122fdf2882a967207f88e85c5702e9`](https://github.com/cordiverse/cordis/commit/b73c75ce07122fdf2882a967207f88e85c5702e9)，2026-03-30：Include 声明 `inject=['loader']`，entry 可选，支持 loader 外的代码挂载，并 await 初次 root.update。 [`e20aef4e7512a222bb8eb461bba9a3cfde570062`](https://github.com/cordiverse/cordis/commit/e20aef4e7512a222bb8eb461bba9a3cfde570062)，2026-04-18：把文件定位移至构造函数，用继承后的 `this.ctx.baseUrl`，再将子树 baseUrl 设成文件目录。两次 parent diff 已核验。

**现态。** Group 仍要求有 loader entry，`super(ctx, ctx.fiber.entry!.parent.tree)`；Include 才能不在某个配置 row 下直接挂载。Group 的 `group: true` entry 本身始终保持 enabled，disabled 由后代遍历祖先 options 判断，因此“停用组”可以保留结构而关闭后代。与 Group 类的 `EntryGroup.key` marker 也不同：前者是配置结构/disabled 语义，后者是插件类的配置载体标记。

**覆盖与边界。** [Group basic/transfer tests L6-L168](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/group.spec.ts#L6-L168) 断言四种 enabled/disabled 转移与实例计数。上述两次早期 Include 修复没有新增专门回归，不能说已在本次验证直接挂载。现态 [Include L108-L129](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/index.ts#L108-L129) 明确同 path 的配置更新在原 Include 内重调度；path 改变交给普通重启。

## 3. 配置求值、更新与完成信号

### L2. eager expression → 每次激活的 raw/effective 分离

**历史。** [`6688d23d344f8a8789e0b59e20cc37408cbf8434`](https://github.com/cordiverse/cordis/commit/6688d23d344f8a8789e0b59e20cc37408cbf8434)，2024-05-29，从字符串插值转向 YAML `!!js` 节点；当时 `evaluate` 吞异常。 [`5589bca52f30c0b43dd17290a2aa6d082fdac0e3`](https://github.com/cordiverse/cordis/commit/5589bca52f30c0b43dd17290a2aa6d082fdac0e3)，2024-08-15，去掉 eval 的空 catch，并让 Entry 对无效配置走错误/cancel 路径。当前最关键的语义改动是 [`143159831b23ee614523eabc007237829d9223c5`](https://github.com/cordiverse/cordis/commit/143159831b23ee614523eabc007237829d9223c5)，2026-10-09。

**最小失败反例。** consumer raw config 是 `{value: {__jsExpr: 'foo.value'}}`，声明 inject foo，而 foo 还没有就绪。旧 Entry 在 `registry.plugin()` 之前插值：依赖 gate 尚未建立就读取服务；即使最初成功，后续 provider replacement 也只剩旧解析值。failed fiber 的依赖快照已撤销时（引入提交称 store，HEAD 称 committed），若先解析新配置才允许恢复，也会无法恢复。

**parent diff 的修复链。**

1. Entry 不再 `_resolveConfig`，只传 raw `options.config`。
2. Fiber 保存 raw `config`，runner 真正执行时经 `internal/config` waterfall 求值和校验；每次依赖恢复/重启都重跑。
3. Loader 注册 config hook，只处理 entry root；代码中嵌套插件继承同一 entry，但其 caller-owned config 不改写、不插值。
4. Group marker 跳过整体插值，保留 entry list 对象关系。
5. `internal/commit` 独立于 `internal/update`。pending fiber 也能保存 raw 更新；已加载时 update listener 获得 resolved 参数，可以 veto restart；保存不再依赖 listener 是否执行。

现态：[Loader hooks L76-L102](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/index.ts#L76-L102)、[Entry patch L85-L92](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/entry.ts#L85-L92)、[Entry init L160-L172](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/entry.ts#L160-L172)。

**测试。** [loader/index.spec.ts L233-L401](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/index.spec.ts#L233-L401)：先 PENDING，provider 出现后 value=1，provider 更新后 value=2；fiber.config 仍为表达式节点；nested plugin config 保留同一引用；FAILED/committed undefined 后 update 恢复；pending update 持久到 loader data。不是只有 schema 单测。

**代价/残余。**

- raw 已保存不等于新实例已 active，`loader.await()` 只等待当前 tasks/inertia settle，不保证全部成功；它使用 `Promise.allSettled`。依赖永远不出现的 PENDING 本来也不一定有可等待工作。
- 当前 upstream Include 没有 Group 的 marker。静态反例：Include 自身 config 的 patches/initial 嵌入一个本应由子 row 求值的 `!!js foo.value`，Loader 可能在 Include 激活时递归求值，而那时只注入 loader。DSH ledger #15 另给 Include 添加 tree-carrier marker；这部分不是本上游 HEAD 的能力。本次未运行反例，不能标为已复现事故。
- 当前 `EntryTree.update` 的类型禁止改 id/name。文件 reconciliation 虽可传新 name，但已活跃 Entry 的 `_patchContext` 只在 config 改变或 group 时调用 fiber.update，没有 name-change 的显式 re-import 分支。因此不能把“同 id 任意换插件名”写成已支持功能；本次未运行该边界。

### L3. disabled 表达式和配置的信任边界

**失败反例。** YAML `disabled: !!js false` 解析成 `{__jsExpr:'false'}`，旧版只看对象 truthy，无论表达式结果都禁用。修复 [`1d9ad957eb1da28c77ff74b4aab04e8e14231677`](https://github.com/cordiverse/cordis/commit/1d9ad957eb1da28c77ff74b4aab04e8e14231677)，2026-10-13，加入 `_resolveDisabled()` 并在 ancestor chain 上使用。

**现态与测试。** [Entry L64-L82](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/entry.ts#L64-L82)，[测试 L7-L24](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/index.spec.ts#L7-L24) 分别断言 false/true。原节点保留在 options；该测试没有覆盖祖先表达式、抛错表达式或依赖尚未 active。

**真实边界。** disabled 是 mount 判断，早于普通 plugin config 的依赖 gate；不能把 L2 的“注入就绪后求值”套给所有 metadata。当前 `EntryOptions.disabled` 的 TypeScript 声明仍为 `boolean | null`，与运行时支持 JsExpr 的范围不完全一致。`evaluate` 使用 `new Function`、`with(ctx)`、`eval(expr)`；这不是沙箱。JSON 也可构造 `__jsExpr` 对象，辨识并不只靠可信 YAML tag。代码没有 capability allowlist、执行时间上限或禁止副作用。因此安全前提是**配置本身受信任、拥有近似本地代码执行权限**，而非“只是数据文件”。

来源：[evaluate/interpolate/isJsExpr L3-L24](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/utils.ts#L3-L24)、[YAML dialect L16-L24](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/index.ts#L16-L24)。

### L4. await update 不等于子树已经更新：遗漏返回值与 init 窗口

**修复一。** [`1b7d0f263b5345d6c36aa9ff48cd6fe525147726`](https://github.com/cordiverse/cordis/commit/1b7d0f263b5345d6c36aa9ff48cd6fe525147726)，2026-09-03。Group 的 internal/update hook 吞掉 `this.update(config)` promise；Entry `_patchContext` 与 isolate waterfall 也未 await next。调用者 await loader.update 可能在新 child 尚处于 import 中就返回。diff 将 Entry、Group、Include、isolate 的 await 链补齐。

**回归。** [group.spec.ts L171-L229](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/group.spec.ts#L171-L229) 人为使 import 延迟 20 ms，await group update 后立即断言新 bar child 存在/启用。

**修复二。** [`00432efbfddd88fec1c4b0c4a29840259757a064`](https://github.com/cordiverse/cordis/commit/00432efbfddd88fec1c4b0c4a29840259757a064)，2026-10-10，只删两行：旧 `_init()` 在 import 的 finally 清空 `_initTask`，而 `_patchContext` 与 registry.plugin 尚未完成；外部 await/重复 init 会误判 idle。现在只由 `init()` 的 finally 清理完整任务。

**边界。** 该两行修复本身没有加专门测试；后来的 HMR re-enable gate 回归会依赖完整 init 生命周期。Entry.init 在 `_init()` 完成后给 fiber activation 安排 detached observer，失败由 fiber 报告，observer 只通知 loader，故 `await entry.init()` 仍不等于插件成功 ACTIVE。`Entry.update` 的 disabled 分支只是调用 `fiber.dispose()` 后 return，不能自动推出“await disable 已等待所有 async cleanup”。现态见 [Entry L101-L172](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/entry.ts#L101-L172)、[EntryTree.getTasks/await L51-L63](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/tree.ts#L51-L63)。

## 4. Include 的文件协议：不是运行树事务

### L5. 整树写回造成 lost update；journal 在 mutation 时抓取精确 delta

**关键提交。** [`c594d1aa4e901992f8836f9d747d5a640c9b9d58`](https://github.com/cordiverse/cordis/commit/c594d1aa4e901992f8836f9d747d5a640c9b9d58)，2026-09-06，一次公开提交同时重做 Include、增加 journal/patch 文件、修改 Loader commit 协议和大量回归。不能从此 squashed snapshot 臆造中间开发过程。

**parent 的具体失败面。**

- `write()` 把 `root.data` 整体交给零延迟 timer，timer 不返回/观察 `_writeFile` promise；磁盘并发修改可能被旧整树覆盖，rename reject 可逃逸。
- `read()` 在成功 parse 前先更新 content cache；坏文件后的相同内容重读可能被跳过。
- refresh 直接 root.update 原始 data，没有重新 apply patches；Include 同 path 更新没有替换 this.config，去掉 overlay 未必生效。
- 文件驱动 remove 时，先 dispose 后从 store 删除。Loader 把该卸载误认成插件 self-dispose，又持久化 disabled；跨 Group 移动也会被旧 group remove 撤掉。

**当前协议。**

1. `EntryTree.commit(change)` 在 options/group.data mutation 后同步调用，提供 id、group、from、options、legacy；“创建/删除/更新”用字段有无区分。Group remove 先注销 store，并验证 entry 仍属于自己。
2. journal 在提交时计算 per-entry、per-key delta，而不是异步时再读 mutable tree；create→remove 可相互抵消，后续变更 merge。
3. `_read()` 读取新 file snapshot 后，按旧 cache base / 新 file theirs / journal ours 三方 reconciliation。同 key 双边改动、删除冲突、不同 move 都 **file wins 并记录**；不冲突的 runtime edit 留下。
4. `_write()` 写前发现磁盘不等于 cache 就先 dirtyRead；snapshot-and-swap journal，把写入期间新增 edit 放下一轮，失败把 batch 合并回来。
5. `_pendingTree` 只保留最新待 apply 树，`_applyTask` 逐轮执行 root.update；I/O drain 不 await 由父 fiber update 带来的 tree reconciliation，避免循环等待。

现态：[EntryChange/create/update](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/tree.ts#L7-L22)、[Group.remove L36-L49](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/group.ts#L36-L49)、[journal record/merge L34-L88](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/journal.ts#L34-L88)、[reconcile L187-L241](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/journal.ts#L187-L241)、[Include _write L274-L350](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/index.ts#L274-L350)。

**回归。** [sync.spec.ts L11-L148](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/tests/sync.spec.ts#L11-L148) 覆盖连续写 coalesce、refresh 落在 write 内、file remove/disable 不反写、两种 watcher/runtime race 顺序、不同 entry 合并、同 entry file wins、file move + runtime edit、坏文件不覆盖。 [commit.spec.ts L26-L190](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/commit.spec.ts#L26-L190) 覆盖 changes 形状、child self-dispose 不误伤 entry、file-driven adoption、tree 失去 loader 时不持久化 child disposal。

**代价/残余。** 冲突粒度是 entry 的顶层 key；`config` 是一个 key，不是任意嵌套 JSON leaf merge。两方各改 config 的不同子字段也可能进入同 key 冲突。运行树仍 eager mutation，Group 对每个 create 的错误 catch/log 并继续；旧 plugin 不会作为整树 candidate 自动恢复。journal 是文件同步协议，不是 activation transaction。file wins 也意味着 runtime edit 可能被有意丢弃，必须读日志才能知道。

### L6. overlay 的所有权、匿名 id 与坏文件保护

**历史。** [`345636048b648b51daa395e7a4b362a10f9ac492`](https://github.com/cordiverse/cordis/commit/345636048b648b51daa395e7a4b362a10f9ac492)，2026-03-28，首次加入 patches：按 id override、可选 name 防错、向 root/group 插入。L5 的 `c594d1aa...` 后来改为 fresh clone，并把新插入 row 即时加入 index，后面的 patch 可继续配置它。

**现态机制。** `PatchIndex` 区分 file-owned、某个 patch override 的 key、某个 insert 拥有的整个 entry；同 key 最后一个 patch 获胜。runtime 编辑 patch-owned 字段应写回父 Include config 的 patches，不把 overlay 烘焙进被 include 的文件。代码会调用 owning Include fiber.update，若 Include 由代码直接挂载、没有 entry，内存 patch 仍更新但明确 warn 无法持久化。

**反例。** 子文件给 foo 配置 value=1，父 patch 将其覆盖为 2，运行时改成 3：若直接 dump 最终树，会把 3 写入子文件，之后移除 patch 也无法恢复原始 1。当前 routeJournal 保留各层所有权。匿名 row 则按 parent+完整 options 与上次匿名快照匹配，邻居变化不重启不变 row，自动 id 在下一次真正写文件时才落盘；其身份是内容启发式，不是作者提供的永久 identity。

**坏文件。** parse/顶层 array 校验成功后才更新 cache；空文件/截断文件不会被当空树；refresh warn 并保留旧 tree。初次 `initial` 仅在 read-stage ENOENT 时生效，不会拿默认模板覆盖既有但损坏的文件。此保护不等于插件 schema/activation 验证整树后才 commit。

来源：[patch application L43-L108](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/patch.ts#L43-L108)、[owner index/routing L111-L261](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/patch.ts#L111-L261)、[read validation L235-L271](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/index.ts#L235-L271)、[anonymous matching L390-L433](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/index.ts#L390-L433)。

**测试。** [patch.spec L223-L242](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/tests/patch.spec.ts#L223-L242) 的 later patch addresses earlier insert；[reload.spec L66-L134](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/tests/reload.spec.ts#L66-L134) 的重应用、移除 patch 恢复、坏文件后继续 reload、initial 不覆盖；[sync.spec L150-L251](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/tests/sync.spec.ts#L150-L251) 的 parent patch routing、insert、匿名稳定、只读文件保留内存变化。

**残余。** YAML dump 是重新序列化，不是保留注释/排版的 CST 编辑；最顶层仅校验 Array，row 级错误之后各自处理；patch warning 不是整批拒绝。DSH 的 `applyEntryPatches`/`entryListSchema` 是额外根导出，当前上游没有相同工具接口。

### L7. 写入重试、flush 的确切保证，以及“完成不等于落盘”

**当前实现及来源。** L5 提交引入带 pid 和实例内递增 seq 的临时名 `.<basename>.<pid>.<seq>.tmp`，写完再 rename；EACCES/EPERM/EBUSY 最多 10 次重试（初次加重试共 11 次），每次线性 backoff 20×n ms。若提供 expected text，每一次 rename 尝试前重新读目标，变化则 StaleWriteError，回到 read/merge。临时文件在失败时尽力清理。源码：[Include L353-L381](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/index.ts#L353-L381)。

**后续修复。** [`7580bfc8e1dd5aa7ffa242a98ed2f50cb90a4763`](https://github.com/cordiverse/cordis/commit/7580bfc8e1dd5aa7ffa242a98ed2f50cb90a4763)，2026-10-10，将 pre-rename read 的 `.catch(() => undefined)` 改成只把 ENOENT 当 missing，其他异常抛回。否则权限/I/O 错误也被误认作外部改动，反复进入 reconcile，错误类别失真。该小提交没有新增回归。

**已有回归。** [write.spec L50-L121](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/tests/write.spec.ts#L50-L121) 注入 rename 错误，断言 transient 成功、retry 等待时外部编辑不会覆盖、其他 error 不重试、达到次数上限仍保留 change；[sync.spec L266-L291](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/tests/sync.spec.ts#L266-L291) 验证 dispose 前重试/flush。

**必须限定的保证。**

- `_loop()` catch/log 写入错误，journal 仍在内存；只读或缺失文件同样可以让 flush resolve。`flush()` 意味着当前安排的处理轮次 settle，**不保证所有 pending edits 已持久化**。`stop()` 在 teardown 再调度一轮写入并等待，然后 stop tree，也没有 DSH writer 的“终态失败 rethrow”契约。
- `flush()` 注释说它不同于 refresh 会等 writes，但当前 `refresh()` 实际 `return this.flush()`；应以源码为准，不能照抄这句过时注释。
- expected-content recheck 降低竞态但不是跨进程原子 compare-and-swap：最后一次 read 与 rename 之间仍有窗口。rename 的原子可见性也不自动等于断电耐久性；没有 fsync 或跨文件事务。

### L8. id、移除原因与意外自禁用

**identity 修复。** [`518b8bc8a390c212c6b0e0db5bc5e2e36b5ab58e`](https://github.com/cordiverse/cordis/commit/518b8bc8a390c212c6b0e0db5bc5e2e36b5ab58e)，2026-10-10，禁止 local id 带 `:`。原先 store 可以有 `3:4`，resolve 却把它拆成树路径，产生不可寻址 entry。测试将坏 row 与正常 id=2 并列，断言坏 row 不在 store、正常 row ACTIVE，体现 per-row containment 而非整文件拒绝。见 [ensureId L65-L75](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/tree.ts#L65-L75)、[test L217-L230](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/index.spec.ts#L217-L230)。

**self-dispose 历史。** [`9797afb8a21852d0e27daca419eaf737bb2f33c3`](https://github.com/cordiverse/cordis/commit/9797afb8a21852d0e27daca419eaf737bb2f33c3)，2026-03-24，先处理 loader 自己卸载不应写 disabled；L5 journal 改动处理 file remove 与 cross-group adoption。 [`9cad5e8e03ac718c2033ed0f17a744735daac152`](https://github.com/cordiverse/cordis/commit/9cad5e8e03ac718c2033ed0f17a744735daac152)，2026-10-14，进一步排除 parent UNLOADING，避免 parent 失去依赖带走 children 后把 children 永久写成 disabled。

**现态。** [Loader L104-L149](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/index.ts#L104-L149) 逐项排除 creation、非 tracked fiber、非 entry root、registry.delete 发起的 HMR、tree disposal、parent unloading、store 已移除、配置禁用；只有剩余真正 self-dispose 才 commit disabled。 [parent teardown regression L403-L450](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/index.spec.ts#L403-L450) 验证 parent 依赖消失后 children options 保持 enabled。

**取舍。** 生命周期事件本身不足以表达用户意图，需要 runtime/store/parent 状态联合区分；因此发布时机、卸载顺序会影响持久化。这也是为什么 exact object identity 和 unregister-before-dispose 在这里有实际作用。

## 5. 模块解析与 Node 兼容性

### L9. no-internals fallback 的两次 helper 设计，及其失败恢复

**历史链。** [`27900141259de482ebf39db24452829a5addc4fe`](https://github.com/cordiverse/cordis/commit/27900141259de482ebf39db24452829a5addc4fe)，2026-03-25，在配置目录写 `.loader.mjs`，由它包装 import，以正确定位相对路径。两天后的 [`bacf5412d36706cbc41fbc3908bf4d965965ee82`](https://github.com/cordiverse/cordis/commit/bacf5412d36706cbc41fbc3908bf4d965965ee82) 删除该写文件方案，relative specifier 直接 `new URL(name, baseUrl)`，bare specifier 仍 `import(name)`。

**剩余反例。** loader 安装在 A，用户项目 B 有自己的 `fixture-dep`、subpath export 和 package self-reference。写在 loader 源文件中的 bare import 以 A 为解析锚点，找不到 B 依赖或加载错版本。 [`c2835d833cb097b246264f8f62c96bc5e25c3412`](https://github.com/cordiverse/cordis/commit/c2835d833cb097b246264f8f62c96bc5e25c3412)，2026-09-06，重新引入不同职责的 helper：找到 baseUrl 最近的 package.json scope，在 `<scope>/.cordis/resolve.mjs` 使用单参数 `import.meta.resolve`，得到 URL 后由 loader import。先写 `.gitignore`，避免 helper 污染版本控制；按 scope cache promise。

**当前入口。** `cordis:` 从 loader.builtins 取对象；有 internal 用其 parent-URL import；无 internal 相对路径用 URL；其他 specifier 尝试项目 resolver。helper 无法创建时（例如只读项目），降级原生 `import(name)`，**这可能重新失去项目锚点保证**，不是等价成功路径。来源：[EntryTree.import L134-L156](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/tree.ts#L134-L156)、[resolve.ts L10-L99](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/resolve.ts#L10-L99)。

**进一步失败。** Windows 目标文件被扫描程序暂时占用，原 helper 每次重写/rename，失败后把 undefined 结果永久 cache；下一次访问仍无法恢复。 [`db20555225887a3e8a752530cf1e7e8701bd21f7`](https://github.com/cordiverse/cordis/commit/db20555225887a3e8a752530cf1e7e8701bd21f7)，2026-10-14：相同内容直接复用，三种 transient error bounded retry，失败清 tmp，undefined cache 删除以允许下次重建。

**回归。** [resolve.spec L46-L89](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/resolve.spec.ts#L46-L89) 覆盖 project dep/subpath/self-reference、scope 而非 baseUrl 子目录、ignore、自复用、无项目拒绝；[L91-L174](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/resolve.spec.ts#L91-L174) 用 fs.rename fault injection，EBUSY 11 次与 ENOSPC 1 次、无遗留 tmp、后续恢复。测试注释说明单纯 openSync('r') 不会可靠模拟 Windows deny-delete，故使用精确故障注入。relative 和 bare 的 EntryTree 组合测试见 L176-L201。

**收益/代价。** 普通加载可以脱离 internals，项目解析可复用 Node resolver；代价是在项目内创建 helper、依赖可写文件系统，并保留不能保证等价的 fallback。helper 返回 undefined 才清 cache；其动态 import 若自身 reject，当前代码没有在该分支清 rejected promise，不能把“所有 preparation/import 失败都可自动恢复”作为既有保证。

### L10. 按 Node major 猜私有 API 的失败，以及降级路径

**早期依赖声明。** [`ead7215a98f8b28cb486462b40d35ee2d9d85aca`](https://github.com/cordiverse/cordis/commit/ead7215a98f8b28cb486462b40d35ee2d9d85aca)，2024-08-25，在 HMR 构造时明确要求 internal loader，不再到处非空断言后失败。 [`a6f8a97d1ce8d08746d97667cba7f1abe5b46926`](https://github.com/cordiverse/cordis/commit/a6f8a97d1ce8d08746d97667cba7f1abe5b46926)，2026-03-25，添加 v1/v2 类型、反转 resolver 参数适配、双 cache 清理；当时用 Node major >=24 判断 v2。

**反例与修复。** [`2df12b5fa2d2dba34df1cdb1713c539c17f092af`](https://github.com/cordiverse/cordis/commit/2df12b5fa2d2dba34df1cdb1713c539c17f092af)，2026-09-03，提交明说移植自 DSH `675efe73f2d83202eccf145f8d9da14905c526d3`。仓库给出的反例是 Node 24.0–24.11.1 仍是 v1，v2 在 24.12.0 才出现；resolveSync 两者 arity 都是 2，无法凭参数数目分辨。现在检测 `getOrCreateModuleJob` 为 v2，`getModuleJobForImport` 为 v1，未知形状返回 undefined 而不猜。这里的具体 Node 版本区间来自修复源码与提交说明，本次没有运行该版本矩阵。

**可达方式不等于稳定性。** [`15a7b80d34b5d68b9a1731f65ef656abcec4c7b3`](https://github.com/cordiverse/cordis/commit/15a7b80d34b5d68b9a1731f65ef656abcec4c7b3)，2026-07-15，允许 optional `node-addon-require-builtin` 获取 internals，不必仅靠 `--expose-internals`。二者只是获取方式，都会触及相同私有 API。loader 在 Node major <22 直接不提供 internal；这不等同于整个 Cordis runtime 的最低版本声明。

**回归与覆盖限度。** [internal.spec.ts L4-L16](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/internal.spec.ts#L4-L16) 对运行中的 loader 按 tag 调 resolveSync，断言 node:path；没有模拟所有未知 shapes。HEAD CI 声明 Windows/macOS/Linux × Node 24/26，未固定 Node 24.9/22；不能从“CI Node 24”推导旧小版本路径持续受测。来源：[internal.ts L99-L133](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/internal.ts#L99-L133)、[CI matrix](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/.github/workflows/build.yml#L61-L83)。

## 6. HMR：边界识别、三阶段与身份

### L11. nested HMR 重建两次，旧资源尚未 drain，又试图全批回滚

**早期局部修复。** [`00278924a984fedfaffb4bc3d5eb7d8e76215643`](https://github.com/cordiverse/cordis/commit/00278924a984fedfaffb4bc3d5eb7d8e76215643)，2026-09-01：迭代 runtime.fibers 先 snapshot；parent 已 disposed 的 child 不重建；rollback 只处理真正 touched 的插件，不能重建尚未更换的 runtime。这是实际存在过的补救，不是当前全部算法。

**关键重构。** [`b280b6c57b82361e6cd5d64c2148eeea16cc6d80`](https://github.com/cordiverse/cordis/commit/b280b6c57b82361e6cd5d64c2148eeea16cc6d80)，2026-09-05，明确从逐插件 delete→reload→失败恢复转为三阶段。parent diff 删除了卸载后 restore old plugins 的 catch/rollback 分支。

**四个失败反例。**

1. host 的更换本身重建 subtree，同时 HMR 也重建同批 child，出现重复实例。只检查 direct parent 仍不够，中间 fiber 可能活着，更上层 ancestor 已失效。
2. old plugin async disposer 尚占端口/资源，new apply 已开始，资源重叠。
3. 为防重叠而等整批全部 drain，会让不相关 fast plugin 被 slow plugin 阻塞。
4. 改 A 的私有文件时，顺着共享但未改变的 dependency 扩大 accepted，会误重载 sibling B。

**当前处理。**

- accepted 用于判断哪些插件真的受 changed dependency 影响；invalidatedModules 另含这些插件完整可管理依赖子树，防止清 cache 与选中插件互相扩大。
- 第一阶段备份 ESM loadCache 与 CJS require.cache，删除后 import 全部 replacement，已存在 runtime 时检查 registry.resolve 的插件形态。语法/import/invalid-export 失败则恢复这些 cache 记录；旧 fiber 尚未动。
- 第二阶段同步删除所有选中 runtimes，先 snapshot 每个 runtime 的 fibers。registry.delete 发起 dispose/使 uid 失效后，沿全 ancestor chain 筛掉将由祖先重建的 descendants。
- 第三阶段每 fiber 并发：等待自身 inertia，再注册 replacement，保留各自 raw config。一个 slow fiber 不阻塞另一个已 drain 的 fiber；每个路径只记一条 reload log。
- 第三阶段无旧代码回滚。fiber apply 报错通常由 fiber system 处理；HMR 不等待所有新 activation 完成才发 `hmr/reload`，所以该事件不是“所有插件健康”的审计证明。

现态：[graph selection L304-L349](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/src/index.ts#L304-L349)、[cache/import stage L351-L416](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/src/index.ts#L351-L416)、[unload/rebuild L418-L499](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/src/index.ts#L418-L499)。

**回归。** [tests L349-L434](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/tests/index.spec.ts#L349-L434) unchanged common dependency 不重载 sibling、语法错误保留旧插件后恢复；[L974-L1235](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/tests/index.spec.ts#L974-L1235) 深层 ancestor、slow overlap=0、fast 在 slowReleasedAt 前恢复、malformed export 旧 disposer 次数不增、同模块多 entry 各自 config 留存；[L872-L935](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/tests/index.spec.ts#L872-L935) 明确描述 apply 失败旧 handler 消失，下一次源码修改恢复。

**残余与取舍。** cache rollback 不能撤销模块 top-level 外部副作用；备份仅限选中的 URL/已有 CJS entries，不是完整进程快照。per-fiber drain 保护同一代实例的资源交接，但不提供全应用原子切换。保留 failed runtime 的策略减少 rollback 生命周期复杂度，代价是坏 apply 会造成服务不可用直到修正。

### L12. async unload 期间用户改了配置：等待后必须重读当前意图

**提交。** [`fabd555a087ee51252518c4a424792809c20b76a`](https://github.com/cordiverse/cordis/commit/fabd555a087ee51252518c4a424792809c20b76a)，2026-10-13。

**反例。** HMR stage 3 等 old cleanup；期间用户 disabled/remove entry，旧算法仍按 snapshot 创建新 fiber。若 disable→re-enable 已触发 init，则 HMR 又装一个 duplicate。更深一层，child 的 host 已重建，旧 child 不能在 disposed parent context 注册；另一个情况是活 host 复用了 stale plugin 作为 child，这个 child 应重建，却不能把 host.entry.fiber 指针抢走。

**修复。** drain old inertia 后循环等待 entry._initTask（不只 await 一次，因为等待期间可能出现第二次 init）；再检查完整 ancestor、entry 是否仍是 store 中同一对象、disabled、entry-root 是否已有 live replacement。只有 root fiber 更新 entry.fiber；nested child 保持 host root ownership。见 [HMR L456-L495](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/src/index.ts#L456-L495)。

**回归。** [L1373-L1601](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/tests/index.spec.ts#L1373-L1601) 用显式 Gate promise 停在 unload，并断言 disabled/remove 的 applies=0、第二次 re-enable 只产生它本该产生的两次 apply、最终一个 live uid、host root 不被 child 夺走、替换 host 后不报 failed reload。它比“等两秒看没崩”更直接证明竞态修复。

**取舍/残余。** 这解决的是 await 后 snapshot 过期，未增加全局配置/HMR事务。entry id 相同也不足够，必须同一 Entry object；`_initTask` 被提升为跨模块协作屏障，因而 L4 的完整 task 生命周期尤其关键。

### L13. module namespace、runtime callback 与公开加载边界

**当前支持。** Loader.unwrapExports 先取 `.default ?? namespace`，若 `__esModule` 再 unwrap 一层，兼容特定 esbuild interop。registry 对 object plugin 取 `.apply`，同一 callback 可持有多 fibers。HMR 通过每树 baseUrl+name 解析 ModuleJob，拿 namespace unwrap 后作 stalePlugins key。源码：[unwrap L182-L188](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/index.ts#L182-L188)、[registry resolve L144-L155](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L144-L155)、[HMR candidates](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/src/index.ts#L308-L349)。

**export 反例。** namespace 上 named-export `inject`/`Config`，又 `export default apply`，Loader 选择裸 default function 后不会把 namespace metadata 自动合并过去。DSH 有真实事故与组合测试；upstream 当前 unwrap 仍相同协议。本页不宣称该 DSH 事故发生在 upstream，也不把“TypeScript import 成功”当成插件元数据正确。

**仍缺少的精确来源身份。** upstream Entry 没有 DSH 后加的 `moduleNamespace` 字段。两条 entry module 不同，却 re-export 同一 callback，可在 registry 汇入同一 runtime，而 HMR stalePlugins 又按归一化 plugin key 合并/区分；这不是“每个 moduleNamespace 总能独立更换”的保证。当前 multiple-entry test 证明的是同文件/同 runtime 多 config 的重建，未证明多 namespace re-export 共 callback 分裂/合并的通用正确性。属于静态身份边界，本次未运行反例。

**加载图边界。** `loadDependencies()` 跳过 `node:` 和 `/node_modules/`；entry module 是原子 reload unit，但不代表所有 npm 深层依赖/包清单都能热升级。externals 来自 main entry 的可见内部 ModuleJob graph；root 配置之外的 host/unmanaged plugin 不自动成为可定位 entry。当前只有文件 `change` handler，没有 DSH package-manifest/profile reconcile 流程。

**并发边界。** HMR 通过 debounce 合并短时间通知；timer 的 debounce 只是 setTimeout，不等待前一个 async callback。HMR 没有显式全局 reload mutex，`accepted/declined/stashed` 是实例字段；测试确实覆盖 rapid reload 和前一代 init 尚未结束的新 batch，但不能推出任意重叠 batch 的串行可线性化保证。来源：[HMR watcher L165-L197](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/src/index.ts#L165-L197)、[timer debounce L107-L145](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/timer/src/index.ts#L107-L145)。这不是已复现数据丢失报告。

### L14. 没有 internals 也能 watch：解耦后要处理路径、忽略规则和 owner

**降级修复。** [`303cfd21e41aa4168d83419efe4196c414cce3d2`](https://github.com/cordiverse/cordis/commit/303cfd21e41aa4168d83419efe4196c414cce3d2)，2026-09-05，移除 HMR constructor 的硬失败，未知/不可达 internals 时只警告，仍 watch 配置和发 change event。测试 [L1305-L1371](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/tests/index.spec.ts#L1305-L1371) 人为清 internal，断言能启动、源码只发 change 不替换、配置仍 reload。

**解耦。** [`caab04ecf5c5718b974a4b556a8e29d830defd1b`](https://github.com/cordiverse/cordis/commit/caab04ecf5c5718b974a4b556a8e29d830defd1b)，2026-09-08，新增 `ctx.hmr.watch(path, callback)`：显式 watch 可越过 root/ignored，多注册不互斥，callback 全部 settle 后才处理同次 module change；每个 callback 异常被 warn containment。Include 改为可选注入 hmr，自行 watch filename，HMR 不再遍历 Include 私有结构。

**owner 取舍。** watch 注册用 ctx.effect，owner 卸载移除 callback；底层 watched path 集合只增长，不 unwatch，因为该路径也可能被普通 root watch 覆盖，unwatch 会误伤其他需求。最终 HMR service cleanup 关闭 watcher。它降低耦合，但短命显式 watch 的物理 watch 可能保留到整个服务卸载。源码：[watch L200-L227](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/src/index.ts#L200-L227)、[Include hmr injection L132-L134](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/src/index.ts#L132-L134)。

**三个具体平台修复。**

- [`91708e7befacbd7990f8dacf90c330c09103e809`](https://github.com/cordiverse/cordis/commit/91708e7befacbd7990f8dacf90c330c09103e809)，2026-10-10：Windows 大小写不同的 baseDir/absolute path，经 relative→resolve 往返统一 watch key，匹配 Chokidar 回报。测试在 Windows 分支改变大小写。
- [`a71c65892e3c1dc74079f6e2fe4f20de8a9be66b`](https://github.com/cordiverse/cordis/commit/a71c65892e3c1dc74079f6e2fe4f20de8a9be66b)，2026-10-14：picomatch 的 glob 只用 `/` 分段，relative path 中 Windows separator 改成 `/`；新增 [ignore.spec.ts L14-L45](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/hmr/tests/ignore.spec.ts#L14-L45) nested ignored directory 回归。
- [`bbc1103a1eb504c6e45fe26d97f800def9ce7bf2`](https://github.com/cordiverse/cordis/commit/bbc1103a1eb504c6e45fe26d97f800def9ce7bf2)，2026-10-14：Include 的 `C:\\app\\cordis.yml` 不能被 new URL 当 `c:` scheme，drive-letter 路径单独 pathToFileURL；[path.spec.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/include/tests/path.spec.ts) 只在 Windows 执行。

另外 [`ade19d057b93b938c0ed2631fe736469ea365a33`](https://github.com/cordiverse/cordis/commit/ade19d057b93b938c0ed2631fe736469ea365a33)（提交日期 2026-10-10 UTC+8）给 process.argv[1] 缺失加 guard，避免 REPL、node -e、部分打包入口在收集 externals 时抛错；该提交没有新增测试。当前路径规范化并非 realpath canonicalization，没有 DSH Windows short-name/alias 的同等保证。

### L15. Loader isolate 移动：七步协议、realm identity 与 blocked target

**分层。** core 的 `ctx.isolate(name, symbol)` 派生访问视图；Loader 的配置 `isolate: {svc: true | "A"}` 还要管理可持久化的 label、entry 移组和已存在服务的 slot。`true` 使用该 Entry 的 LocalRealm，symbol 描述后缀为 `#<local-id>`；字符串使用当前 Loader isolate 插件闭包中的 GlobalRealm，后缀 `@<label>`，同 label 的 rows 共享同服务名的 symbol。这里“Global”是该 Loader 管理范围内共享，不是跨进程全局注册表。没有覆盖的 name 从父 context isolate 表继承。见 [Realm 定义 L25-L65](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/isolate.ts#L25-L65)、[realm access L67-L90](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/isolate.ts#L67-L90)。

**历史。** [`1d2b0da0950317140fe0fdf742c6fad3c43c312f`](https://github.com/cordiverse/cordis/commit/1d2b0da0950317140fe0fdf742c6fad3c43c312f)，2025-03-25，把分散的 before/after-patch 状态改成 `loader/patch-context(entry,next)` 一条可包围核心更新的 hook。 [`63a9ec55486ad9def8077708310f1a91599ba9ed`](https://github.com/cordiverse/cordis/commit/63a9ec55486ad9def8077708310f1a91599ba9ed)，2025-08-30，将 delimiter 表从 Loader 字段搬入 isolate 插件闭包。L4 的 `1b7d0f263b5345d6c36aa9ff48cd6fe525147726` 再补 `await next()`，因此下列步骤不会越过未完成的嵌套 reconciliation。三次实际父差异均已核对。

**HEAD 七步（不是原子事务）。** [config/isolate.ts L92-L151](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/isolate.ts#L92-L151) 的源码注释明确编号七步：

1. 根据新 parent 的 isolate 原型与 entry.options，生成新 name→symbol map。
2. 对改变的 name 生成 diff，记录 old/new symbol 和 entry/provider 的 delimiter identity；它用于辨别 provider 是否属于此次移动的子树，不能只看同名服务。
3. 重接 entry context 的 isolate/intercept 原型，并替换自身覆盖项；Entry 的 next 还会重接 `entry.ctx` 原型。
4. await next，允许必要的 config/group update 完成。
5. 只有 delimiter 匹配、old impl 存在、target slot 空时，原位把**同一 Impl**搬到新 symbol，删除旧 slot，并更新 `impl.isolate`；因此 isolate-only move 可以不重启 provider。
6. 按 old/new symbol 和 delimiter 条件筛选 `reflect.notify` 对象，避免无关 realm 一起 reload。
7. 删除当前不再需要的 delimiter；另在 partial-dispose 时扫描 Loader entries，清理已无引用的 named realm/service symbol。[partial-dispose 实现](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/config/isolate.ts#L154-L171)。

**blocked target 反例。** A 与 B 各有一个 svc provider，A 的 entry 改成 label B，目标 B 已占用。第五步不覆盖 B，也不删除 A：context 的目标 isolate 与该 provider 实际持有的 slot 可以不同。旧 disposer 若仍捕获最初 key，经历成功移动后会留下新 slot 的幽灵 impl，甚至删掉后来复用旧 key 的另一个 provider；若只用现 context 来发撤销通知，又会通知错 realm。

**修复及现态。** [`147e4f2908a95f365157d9669f71f5f5e3a1e3a6`](https://github.com/cordiverse/cordis/commit/147e4f2908a95f365157d9669f71f5f5e3a1e3a6)，2026-10-13，加入 Impl 实际 `isolate` 字段，第五步移动时更新它，core 清理时 compare-and-delete 同一 Impl，并按实际 slot notify。次日 `9cad5e8e03ac718c2033ed0f17a744735daac152` 将这里的 provider 引用读取从 impl.fiber 改成 impl.ctx.fiber，并带入核心 binding 清理屏障。核心清理细节见 [core 专题 K05](core-lifecycle-history.md)；这里覆盖 Loader 的迁移算法，不重复把 core 屏障当 Loader 的事务。

**回归。** [isolate.spec L6-L140](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/isolate.spec.ts#L6-L140) 检查 relevant/irrelevant service 改动；[L142-L455](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/isolate.spec.ts#L142-L455) 覆盖 named realm、nested realms、换 provider/consumer；[L457-L538](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/isolate.spec.ts#L457-L538) 覆盖移组；[isolate-provide L69-L142](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/isolate-provide.spec.ts#L69-L142) 验 impl identity 保持、旧 symbol 可复用、随后 reload 无幽灵；[L280-L353](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/tests/isolate-provide.spec.ts#L280-L353) 对 fiber/provide 两种 disposal 验 blocked move 后只通知/停用 A consumer，B 仍 ACTIVE，A consumer cleanup 完成前 provider disposal 未结束。

**收益/代价。** 可以在不重建 provider 的情况下移动服务可见范围，并保持不相关 realm 稳定；代价是 context topology、runtime service slot、provider identity 必须分别保存。blocked move 后“配置写成 B”不等于“服务已迁移到 B”，isolate 也不是安全沙箱；后续 cleanup 必须看 actual slot。此协议没有全树 validate-then-commit 或自动撤回 options/prototype mutation 的机制。

## 7. 三种失败策略必须分别描述

| 入口 | 此上游基线实际策略 | 不能宣称 |
| --- | --- | --- |
| Include parse/顶层形状失败 | 不替换成功 cache，日志报告，旧 tree 保留，后续文件修正可恢复 | 任何无效 plugin/schema 都会保持整树不变 |
| Include runtime/file reconcile | eager 修改 tree，journal 做持久化合并，冲突 file wins；部分 row 失败可以局部留错 | tree transaction、所有 entry 同时生效、flush 成功等于 durable write |
| HMR stage 1 re-import/invalid export | 还原已备份模块 cache，旧 plugin 未卸载 | top-level side effect 事务回滚 |
| HMR stage 3 activation | 等旧 fiber drain 后创建新 fiber；apply 失败按冷启动失败处理，下次文件更改重试 | 自动重新挂旧 plugin、hmr/reload 表示全部 ACTIVE |
| external/framework 文件变化 | 调用 loader.exit 扩展点 | 当前默认 bin 已具备完整 supervisor 重启 |

## 8. 与 DSH 的精确差异

DSH 的 [vendor manifest/ledger](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/README.md#L13-L59) 记录：core/loader 基底为 upstream `56b3d4f725681cf4556c1a8695a709cc3b6eed74`；include/group/hmr 等来自其 fork `abb0a307cb1d3b0947f455d590cf5ba922d4caa4`。ledger 中“upstream 仍如何”的措辞描述的是 vendoring 时参照，不能代替 2026-10-14 的上游现态。

| 主题 | 此 upstream HEAD | DSH 固定基线 |
| --- | --- | --- |
| internal runtime-shape detection | 已于 `2df12b5f...` 移植，可核对完整提交 | ledger #19 保留其本地来源说明 |
| lazy config | 已有 `14315983...` 的 raw/effective hooks | 同类端口另给 Include 加 tree-carrier marker |
| disabled !!js | 已有 `1d9ad957...`，祖先检查使用表达式 | ledger #18 的本地实现；不能以 ledger 推断上游未支持 |
| Include file/runtime 合并 | journal/三方 merge/owner routing | 不同 resilient/debounced writer；其 stop terminal-error 语义不能套此上游 |
| patches 工具 API | 内部 patch.ts 有 applyPatches；根未导出 schema/纯 patch 函数 | `applyEntryPatches` 与 `entryListSchema` 为显式本地导出 |
| volatile config | 没有跨 schema volatile ref / loader volatile-update 协议 | ledger #22 横跨 Cosmokit、Schemastery、Cordis、Loader |
| entry module identity | 未保存 raw `moduleNamespace` | ledger #23 明确保留 namespace 给 DSH HMR |
| 源码更换失败 | stage 1 cache rollback；stage 3 不恢复旧插件 | 实际 `packages/boot/hmr` 有独立 source replacement 恢复路径 |
| 包升级/profile reconciliation | 本页代码无同等 profile/package-manifest 流程 | `packages/boot/hmr` 与 vendored hmr 不同，具有单独策略 |
| 模块路径与发布 | source exports/files 有待产物核实；无 realpath alias 全覆盖 | scoped 包、src 发布、native TS/双格式及 path canonicalization 是本地修改 |

特别是 DSH 的“当前 config tree 非事务”与 upstream 的“三阶段 HMR 不做 activation rollback”是两条各有证据的结论；不能把 DSH 曾引入又撤回的 candidate transaction 当成 upstream 发展史。

## 9. 工程亮点、成本与适用前提

| 已观察到的工程点 | 可验证收益 | 成本与前提 |
| --- | --- | --- |
| Loader/Include/Group 分离 | 内存树可以独立使用，持久化和分组可组合 | 用户需理解 Group 与 subtree 不同；默认 Loader 不承担全部 CLI 工作 |
| raw/effective config 分离 | 服务就绪后求值；provider 换代重新计算；pending update 能保存 | 存储状态与生效状态分离；Include 内嵌树等载体要另处理 |
| mutation-time journal | async I/O 期间不依赖可能滞后的 live tree；不同改动可合并 | 顶层 key 冲突、file wins、owner routing 与序列化都成为协议 |
| 先 parse/shape 校验再缓存 | 用户保存半截文件不会拆掉旧运行树 | 并不验证整棵树 activation；坏 row 可部分失败 |
| patch owner routing | runtime 修改回到正确配置层，移除 overlay 可恢复基底 | 多层状态、匿名 id 启发式、直接挂载时未必能持久化父 patch |
| import 预检在卸载之前 | 语法/形态错误不破坏旧插件；减少复杂的 runtime rollback | import 本身可能有外部 side effect；apply 仍可能失败 |
| per-fiber drain 与活状态重读 | 旧新实例不重叠，无关 fast plugin 不被 slow cleanup 阻塞；用户 disable/remove 得到尊重 | 全局不是原子换代，必须维持准确 entry/fiber/ancestor identity |
| runtime shape detection | 不按版本号猜参数顺序，未知形状可降级 | 私有 API 不稳定仍在；实际小版本矩阵有维护成本 |
| 故障注入与受控 Gate 回归 | 精确验证 rename 错误、await 窗口、重复初始化，而非仅 smoke | 一些旧测试仍靠 sleep；静态读到测试不等于环境下通过 |
| watch ownership 与 Include 解耦 | 显式文件可越过 ignored，多 owner 可共存，cleanup 移除各自回调 | watch 底层集合只增长到服务停止；不是任意文件身份规范化 |

## 10. 复核方法、测试边界与后续可验证点

本页用了 `git log -- <path>`、`git log -S <symbol>`、`git diff <SHA>^ <SHA>`、`git show` 和带行号的静态阅读。重点实际 parent diff 覆盖上述逐案引入/修复及回退；早期表格的历史重构与现态反例分开陈述。链接均固定完整提交，不指向漂移的 main。

仓库 `vitest.config.ts` 使用 `--expose-internals`、`tsx`、`@cordisjs/unyaml`；HMR 测试会改写 fixture 文件并等待 watcher。没有这些运行前提时，不能把测试源码当作普通生产 Node 的直接可执行保证。本次没有运行任何这些步骤，也未核验 GitHub Actions 实际结果或 npm 发布产物。

值得分别验证而本次没有冒称完成的边界：

1. Include patches/initial 内的依赖表达式，与 Group marker 的差异。
2. 同 id/name-only config 改动的实际激活结果；不要假设文件更新等价于任意 plugin replacement。
3. 多 entry namespace 共享 callback 的 split/merge，以及非 entry host plugin 的来源归属。
4. 长 cleanup 时多个 HMR batch 的交错；debounce 不是 async mutex。
5. read-only / 持续 I/O 故障时 flush/stop 的可观察持久化结果，以及进程 crash 的耐久性。
6. Node 22、旧 24 小版本、未知 internal shape、无 internals、真实 Windows alias 的分开测试。
7. 当前导出 map 对应实际 npm tarball 的文件完整性；包可见 internal 类型与 Node 稳定 API 不应混淆。

这些是由代码结构明确约束出的验证边界，不是对 Solaris 的功能需求、路线建议或已证实上游事故清单。
