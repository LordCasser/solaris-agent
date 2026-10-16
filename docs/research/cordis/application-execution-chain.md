# Cordis 在真实 DSH 应用中的执行链：从 profile 到一次 read，再到卸载

本文不是给 Cordis 补一个不存在的 Agent。Cordis 负责插件、服务、事件和 effect 生命周期；Agent、Session、工具执行与取消由 DSH 插件实现。入口以 `dsh web`、选择 standard preset、用户要求“读 README.md 前 20 行”为例，并假设没有设置 `DSH_TOOLS_MODE`、没有用户 overlay 改写工具呈现。工具名在这个提交中是 `read`，不是 `read_file`。完整 UI→网络→Agent→模型主线见 [DSH 输入到完成](../deepseek-harness/input-to-completion.md)；这里连续解释那条业务链为什么能找到服务、回调归谁、以及更新/释放后旧调用究竟还能做什么。

## 0. 版本与证据边界

- 实际应用代码全部依据 DeepSeek Harness `571902028a75c64c1d767f4ae5fd099485f0ddf0`，以下简称 **D**。包括它的 `vendor/cordis`、`vendor/loader`，不能替换成另一个 checkout。
- 单独的 Cordis checkout 是 `9aa1415af032f9a8f48253e7138a518da0dc7ed0`，简称 **C**。D 的 vendor manifest 则记载 Cordis/Loader 基于 `56b3d4f725681cf4556c1a8695a709cc3b6eed74`，并有本地补丁。特别是 effect 清理、lazy config、volatile config、Entry fiber 身份和模块身份都已修改。[D vendor manifest 与修改记录](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/README.md#L9-L65)
- 本文只读静态追踪，未启动任何上游应用、未安装依赖、未运行测试。时序例子是依据调用点推导的允许交错，不冒充抓到的真实运行日志；配置分支与 unknown 单独标出。

## 1. 第一份输入是启动参数：它先变成插件树，而非 Agent

`dsh web` 选出 profile。`PROFILE_TEMPLATES.web` 的 bundle 列表是 base、web-app，顺序有意义。launcher 的 `prepareProfile()` 调 `loadProfile()`，把 profile 的 `cordis.yml` 重写为 `[]`；有效应用不是从这份空文件凭空加载，而是按 bundle、profile 用户层、home 用户层、命令行 overlay、telemetry 层叠加 patch。`composeProfile()` 在 import 插件前先创建 runtime resolution，随后 `runProfile()` 调 `boot(..., readProfilePatches(...), prepare)`。[D profile.ts:178–200](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/src/profile.ts#L178-L200)；[D profile-boot.ts:179–235](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/apps/cli/src/profile-boot.ts#L179-L235)；[D profile-boot.ts:313–345](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/apps/cli/src/profile-boot.ts#L313-L345)

这里的 owner 是 launcher。它在首个配置树插件挂载前提供 `profileContext`、冻结的 launch environment、`PluginPackages` resolution、`cmdlineArgs` 与退出/readiness能力。`boot()` 创建根 `Context`，设置 `baseUrl`，先 `await ctx.plugin(Loader)`，再调用 prepare，然后 `mountRootInclude()`。后者把 Include/Group 注入 `loader.builtins`，以固定 id `include` 挂载真实 root 文件和 patches。`ctx.get('loader')?.await()` 等树稳定，再审计 inactive/failed entries；不是“所有 import 成功就算启动完成”。[D boot:1200–1246](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/src/index.ts#L1200-L1246)；[D mountRootInclude:743–789](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/app-boot/src/index.ts#L743-L789)

存储边界也已经分开：profile YAML/patch 是磁盘上的声明；Loader Entry/EntryTree 是进程内的编排对象；Fiber 是某次插件应用的运行实例。三者不是同一个配置对象、也不等同业务 Session 的日志。

## 2. 一个配置 row 怎样成为 ACTIVE Fiber

沿 `tool-fs` row 继续：Entry `_init()` 调父 tree 的 `import(options.name)`；`cordis:` 走 builtins，普通包通过 Node module loader、`ctx.baseUrl` 和此前安装的 resolution 路径导入。Loader `unwrapExports()` 优先取 `default`，所以 DSH function plugin 的 `name/inject/Config/apply` 全部 named export；`tool-fs` 恰好没有 default。默认导出 Service class 是另一种合法形状，不能混搭而丢 namespace 元数据。[D Entry:209–238](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/config/entry.ts#L209-L238)；[D tree import:111–128](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/config/tree.ts#L111-L128)；[D unwrap:200–207](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/index.ts#L200-L207)

`registry.plugin()` 用 callback function 作为 Map key，复用 Runtime `{callback, Config, fibers}`，但每次调用都 new Fiber。`Inject.resolve()` 把数组转成 name→null 字典。Fiber 创建子 ctx、把自己的 disposer 先交父 fiber effect 管，再发布 `internal/plugin`；Loader 在这个通知里写 `fiber.entry`，并把 row 上额外的 inject 合并进去。直到通知返回，Fiber 才检查完整依赖。[D Registry:316–335](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/registry.ts#L316-L335)；[D Fiber:234–319](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L234-L319)；[D Loader:129–135](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/index.ts#L129-L135)

因此不是先 eagerly 解析所有 `!!js` 再检查依赖。`_checkImpl()` 只接受 ACTIVE provider；`_refresh()` 用每个 required provider fiber uid 拼 epoch，缺一个就是 INACTIVE/PENDING。开始 `_reload()` 时保存这次依赖 impl snapshot，跨一个 Promise checkpoint 确认 epoch 未失效，再依次走 `internal/config` waterfall、`resolveConfig()`、plugin body。Loader 仅对 entry 根 fiber 做 interpolation，Group/Include/preset 等 tree carrier 保持子配置字面量，避免父 row 提前求值孩子的 expression。Standard Schema issues 抛 ValidationError；异步 Config validator 明确不支持。失败进入 FAILED、清理已收集 effect；注入缺失则等待而不执行 body。[D Fiber:597–695](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L597-L695)；[D resolveConfig:50–61](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L50-L61)；[D lazy interpolation:104–113](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/index.ts#L104-L113)

## 3. Web 的真实接线：host provider + standing preset generation + Agent scope

base 提供 tools、system-prompt、agent-loop、fs-sandbox；agent-loop 启动配置的 agents 是空数组，Web 在请求到来后创建会话。特别容易误读：base 虽声明 tool-fs，web-app 却把它 disabled；Web 的 `read` 来自 `presets/standard.patch.yml` 内 `agent-preset` 的 plugins，而不是一个全局 tool-fs。[D base:488–512](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/bundle/base/cordis.patch.yml#L488-L512)；[D web disables:493–500](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/bundle/web-app/cordis.patch.yml#L493-L500)；[D standard:4–33](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/bundle/web-app/presets/standard.patch.yml#L4-L33)

AgentPreset row inject `agentPresets`，其 async generator `Service.init` yield `await registry.register(config)` 返回的 disposer。Registry 立即 activate：mint generation key，`createScope(owner,key)` 建一个无业务逻辑的 Cordis 子 fiber，把 key 放到派生 ctx；`mountPreset()` 建 PresetTree 并 `tree.root.update(...)`，审计失败 row 和泄漏到 host realm 的 services。generation 记录 `{scope,key,mount,users:0,retired:false}`。这些 tool/prompt contribution 是 standing generation 的，不是每条输入重挂一次。[D AgentPreset:12–29](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/preset/agent-preset/src/index.ts#L12-L29)；[D generation activation:81–121](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/preset/agent-preset-registry/src/index.ts#L81-L121)；[D mount:204–215](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/preset/agent-preset-registry/src/mount.ts#L204-L215)

当业务主线创建 Agent 并选 standard，`agentPresets.mount(agentCtx,id)` retain 当前 generation，`bindScopeParent(agentKey,generation.key)`，用 agentCtx effect 持有 users 引用。Agent 的 scope 查询于是能看见 parent generation 的 tools/prompt，并叠加自身注册。Agent 是 DSH 的 ScopeKey 对象；Cordis Fiber 是插件实例，二者不可互换。generation key、Agent key、service isolate key 也分别解决“注册层继承”“业务身份”“服务 realm”，不是三个别名。[D retain/bind/mount:232–289](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/preset/agent-preset-registry/src/index.ts#L232-L289)；[D scope creation:129–155](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/src/index.ts#L129-L155)

Agent 运行工厂也有明确注册箭头：AgentLoop constructor 先验证配置，创建 FactoryOwnership，再用 `ctx.effect(() => ctx.agents.setFactory(this))` 注册工厂，同时贡献 provider/model prompt variables。AgentRegistry.setFactory 在自己的 effect 中保存去掉 traceable proxy 的 `{target}`；真正 `agents.create()` 才用当前 ownerCtx 重新 getTraceable，并 `Reflect.apply(target.createAgent, receiver, [ownerCtx, options])`。这使 factory 的服务依赖 origin 与创建者的 effect owner 可以不同；工厂 slot、live Agent Map、Cordis Runtime Map 是三层独立存储。卸载 loop 时 slot 清空、FactoryOwnership 停止接受新创建并 await live Agent teardown/startupTasks。[D factory registration:365–390](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/index.ts#L365-L390)；[D factory delegation:360–402](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent/src/index.ts#L360-L402)；[D FactoryOwnership:103–157](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/index.ts#L103-L157)

## 4. Service 是怎样提供的，为什么 register 的 owner 仍是 tool-fs

`ToolRuntime` 构造时 `super(ctx,'tools')`，并注册 `ctx.systemPrompt.tools(context => this.wireSchemas(context.scope))`。`Service` 的 constructor 在实例上安装 tracker（associate=name, property=ctx），调用 reflect.provide。Reflect store 以 isolate symbol 为键，value 是 `{name,value,fiber,check}`，所有权属于 provider Fiber；provider 转为 ACTIVE 后才通知 dependent fibers。[D Tools ctor:850–861](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L850-L861)；[D Service:42–63](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/service.ts#L42-L63)；[D provide/notify:277–335](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/reflect.ts#L277-L335)

tool-fs inject `tools, fs, systemPrompt, workingDirectory`，Config 默认开启 read/write/edit，apply 还检查每个 read cap 为正整数。`ctx.tools.register(...)` 看似调用 provider 实例，但 getTraceable/createShadow 把调用的 ctx 携带进方法；服务共享实例里的注册存储没有复制，方法中的 `this.ctx` 却能用于调用方 effect ownership。因此 `tools.register` 调 `layers.effect(this.ctx,...)` 时，effect 挂在 tool-fs Fiber，而非 tools provider Fiber；scopeOf(ctx) 取到 standing preset 的 key。`systemPrompt.section` 同理。[D tool-fs:19–80](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/index.ts#L19-L80)；[D traceable:165–199](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/utils.ts#L165-L199)；[D register:1071–1095](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1071-L1095)

底下不是 Cordis plugin registry：`ScopedLayers` 是 DSH 的业务注册存储，global layer + `Map<ScopeKey,Layer>`；NamedEntries 是 name→definition Map。插入返回仅删除这次 entry 的幂等 undo，先 yield undo 再发 change，防止通知时重入卸载漏清理。于是“卸载 tool-fs”会删 `read` 和 `tool:read` guidance，但不销毁其他插件共用的 ToolRuntime 服务。[D scope store:23–53,220–265](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/src/store.ts#L23-L53)；[D scope effect](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/src/store.ts#L220-L265)

## 5. 用户的一条输入到达模型前，如何看见这项能力

业务主线把用户文本交给 Agent turn，并请求 systemPrompt assembly。这里接收 `{scope: agent, signal: turnSignal, ...}`。SystemPrompt 先沿 scope parent chain 合并 sections/contexts，scoped 同名项覆盖 global；snapshot tool provider 列表，调用 Tools 的 provider 为这个 Agent 计算 schemas；`read` guidance 的 text callback 此时问 `ctx.tools.get('read',scope)`，不可用就返回空串。它不是在插件启动时永久把 read 文案写死进 prompt。[D read registration:68–84](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/read.ts#L68-L84)；[D assemble:614–680](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/src/index.ts#L614-L680)

然后 caller 是 SystemPrompt service 方法，event receiver 是 `scopeTarget(this,scope)` carrier，payload 是已经组装的 assembly/context。Cordis 的 dispatch 从第一个参数取 thisArg，查询全局 hook registry，根据 receiver 的 Context.filter 筛选 listener-owner ctx，再 bind callback(thisArg)。DSH carrier 保留 service isolate filter，再允许无 scope listener，以及 Agent scope 的祖先 generation listener；兄弟 Agent 的 scoped listener 不匹配。这里 callback 的 `this` 是路由 carrier，不是 Agent，实际 Agent 必须从 payload/context 取。`tools/change` 和 `system-prompt/change` 则无 carrier，故是无 scope 过滤的 registry 通知。[D scopeTarget:158–184](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/src/index.ts#L158-L184)；[D events dispatch:165–175](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/events.ts#L165-L175)

Assembly 的 sections、工具 JSON schema 是这次调用的内存值，注册库随后变化不会追改已经送出的模型 request；下一次 assembly 才重新取值。业务层如何把模型可见内容写进 Session 日志以及发给 LLM，由 DSH 主线负责，Cordis event bus 自己没有持久化这些内容。

## 6. 模型返回 read：gate、实际 body、文件系统、结果

设模型给出 `read({file_path:'README.md',offset:1,limit:20})`。Agent tool scheduler 把 name、arguments、agent、callId、signal 交 ToolRuntime。它不是“找到 callback 后直接 call”。createExecution 建立 execution token，先解析 visible definition 用于模式判断，捕获 finalizer/projector，然后才 snapshot/freeze 参数并保存原 callerSignal、bodyInvoked=false。随后 `tools/pre-execute` waterfall 可 allow/deny/cancel/ask，审批完成后还跑 guard 和 cancellation recheck。[D execution creation:1399–1460](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1399-L1460)；[D prepare:1501–1545](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1501-L1545)

本例 native 分支有真实配置依据：Web tools.mode 取 `process.env.DSH_TOOLS_MODE`，unset 落到 schema 默认 native；standard 没有 PTC presentation row，而 Web preset 默认是 standard。若选 ptc preset 或设置该环境变量，模型只应直呼 `run_code`，程序内对 read 的 bridge sub-dispatch 携带 `parent: exec.token`，再经同一 scheduler/policy/body。此时直接模型调用 read 是“已知但被 collapse”的工具：createExecution 直接返回 final-result/UNKNOWN_TOOL（已取消则 ABORTED_BEFORE_DISPATCH），不进入 pre-execute、ask 或 guards；真正不存在的 name 则仍穿过 policy，最后到 dispatch 查找失败，两个 unknown 路径不能合并。[D Web mode:32–38](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/bundle/web-app/cordis.patch.yml#L32-L38)；[D default preset:583–586](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/bundle/web-app/cordis.patch.yml#L583-L586)；[D tools Config:812](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L812)；[D collapse:1407–1481](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1407-L1481)；[D PTC nested parent:532–545](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/ptc.ts#L532-L545)

允许后 caller 仍是 ToolRuntime；receiver 改成 `scopeTarget(tools,exec.agent)`，payload 是 exec，最内层 next 才是 dispatchToolBody。wrapper 可改 exec.signal，body 前会把原 callerSignal fuse 回来，避免绕过取消。最关键的源码短片段是：

```ts
// D packages/core/tools/src/index.ts:1586–1593
const tool = this.resolveExecution(exec.name, exec.agent, exec.parent !== undefined)
if (!tool) throw new ToolNotFoundError(exec.name)
state.bodyInvoked = true
const returned = await tool.execute(exec.arguments, exec)
const result = this.createSuccessResult(exec, tool, returned)
return isAborted(signal) ? toolAbortedResult(result) : result
```

body 在这一刻再次查 registry，而不是使用准备阶段的 visible 快照。开始后则持有这个 definition 并 await 原 promise，不通过 Promise.race 抛弃它。[D body/around:1567–1634](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1567-L1634)

`read` body 闭包捕获的是注册它的 tool-fs ctx 和 caps。它验证非空路径、offset/limit 正整数及上限，结合 Session workingDirectory resolve FsTarget，再 stat；不存在发 absent observation 并抛 FS_NOT_FOUND，非 regular file 抛 FS_NOT_REGULAR_FILE。存在则按 size/cap 选 readText 或 streamText，buildWindow 限制行数/行长/字节数，返回 `{path,offset,lines,totalLines}`，同步发 `fs/observed`，包含 exec 供 policy 按 Agent 记录。[D read-target:19–33](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/read-target.ts#L19-L33)；[D read body:137–164](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/read.ts#L137-L164)

host 上的 fs 是 SandboxedFileSystem，继承 LocalFileSystem；它对 write/edit 加 policy，read 路径直接继承。LocalFileSystem.resolve 计算 realpath target identity，readText→readWholeText→abortable readFile；streamText→createReadStream({signal})、fatal UTF-8 decoder；binary/invalid text、abort 都是独立失败支路。文件内容是 OS 文件系统输入，不存放在 Cordis service store。[D fs-sandbox:47–62](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs-sandbox/src/index.ts#L47-L62)；[D Local fs:133–180](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs-local/src/index.ts#L133-L180)；[D whole read:392–399](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs-local/src/fsio.ts#L392-L399)；[D stream:492–518](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs-local/src/fsio.ts#L492-L518)

结果仍需经过 canonical output schema/render、post-execute waterfall、final materialization、tools/result 通知，才交回 scheduler/Agent 日志主线。read 的 output.render 生成模型文本，presentationMeta 保存结构化行窗供 UI/replay；不是把 JS FsTarget 或 provider 实例序列化进日志。取消发生在 body 前返回 ABORTED_BEFORE_DISPATCH；已开始成功结果遇到取消变 ABORTED，工具自身结构化失败可保留。所有 async gate/body 都等其 settle；不合作的同进程代码无法由 Cordis 强杀。[D read render/meta:85–133](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/read.ts#L85-L133)；[D tools cancellation:1549–1599](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1549-L1599)

## 7. 具体交错：gate 等待 → reload → gate 放行，旧调用会执行谁

下面是同一个 read 调用的静态时序。假设是替换正在提供该 scope 的 tool-fs 模块/row，而不是只改 preset 声明；后者见下一节。

1. T0：模型已看到旧 read schema。createExecution 看见旧 definition；finalizer/projector 若有则已捕获。read 本身没有这两个 callback，但框架允许其他工具有。
2. T1：`tools/pre-execute` dispatch 对 hooks 做 filter/map，得到独立 callbacks 数组。某个 gate callback await 审批，链暂停。
3. T2：reload 卸载旧 tool-fs，effect undo 删除 NamedEntries 的 read 和 prompt section；change 通知已发。即使那个 gate 自己也卸载，它的回调已经在 T1 的数组里，移除 hook registry 不会从数组撤回它；新加入 gate 也不会加入这一轮 pre-execute。
4. T3：新 tool-fs ACTIVE，注册新 definition。gate 的旧 promise 结束且 next 被调用。取消/guard 重查通过，进入此时才构造的 tools/execute waterfall；它获取的是 T3 的 around-hooks 集合，与 T1 的 pre-hooks snapshot 不必属于同一代。
5. T4：dispatchToolBody 再 `resolveExecution`。若替换已完成，执行新 read；若正处无注册窗口，产生 ToolNotFoundError；若调用已被取消，body 根本不开始。模型早先看见旧 schema不构成执行租约。
6. 若 reload 发生在 T4 body 已开始之后，局部 `tool` 和原 promise 保留；不会自动换成新 body。body 闭包持有旧 ctx，后续读 `ctx.fs` 仍受该 fiber store 生命周期约束。Fiber 完成卸载会把 store 清掉，不能概括为“旧 callback 的所有后续 service 访问一定有效”。已取得的 Node read/stream 则由它自己的 signal 与 promise 管理。

另一个较晚的读取点：如果 post-execute policy 以 `accept.value` 替换 canonical value，postExecute 会再次 resolveExecution，用那时的 definition 校验/渲染 replacement；若工具已移除也会失败。普通 accept/content 路径则保留原结果。因此连“body 已执行完，后处理永远不再查 registry”也不成立。[D post replacement:1811–1827](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1811-L1827)

这个差异直接来自两个主要截断点：

```ts
// D vendor/cordis/src/events.ts:234–242
const cbs = this.dispatch('waterfall', args)
const inner = args.pop()
const next = () => {
  const cb = cbs.shift() ?? inner
  return cb(...args)
}
args.push(next)
return next()
```

以及前面的 `resolveExecution`。结论不是“注册变动立即影响一切”，也不是“一次 turn 全部冻结”：模型 schema、每次 waterfall 的 callback 列表、执行前 definition lookup、已启动 body 各有自己的观察时点。[D events waterfall](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/events.ts#L234-L242)

## 8. 配置更新、代码 HMR、Agent shutdown 是三条不同的释放链

### 8.1 改 preset 配置：旧 Agent 持有旧 generation

如果更改的是 standard 的 plugins 配置，AgentPreset 声明 fiber 更新/重启会调用 unregister：删除 definition、标旧 generation.retired。`collect()` 只有 `retired && users===0` 才 dispose generation.scope。已经绑定旧 generation 的 Agent 继续看旧 registrations；新 Agent retain 新 definition/generation。它不是对现存 Agent 强行广播“立刻换所有工具”。最后一个 Agent scope effect 释放 users 时才回收旧树。[D unregister:81–100](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/preset/agent-preset-registry/src/index.ts#L81-L100)；[D collect:148–157](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/preset/agent-preset-registry/src/index.ts#L148-L157)；[D binding disposer:265–273](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/preset/agent-preset-registry/src/index.ts#L265-L273)

普通 active Fiber.update 会重新 resolve config，走 internal/update waterfall，默认 restart；插件可通过不调用 next 接管更新。PENDING fiber 保留 raw config 等依赖恢复才求值。Entry volatile-only change 则是特殊分支：不重挂，验证 candidate 后原地 commit volatile references，发 instance-local loader/volatile-update；不能据此把普通 read caps 的变更也说成无重启。[D Fiber update:736–752](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L736-L752)；[D Entry update/volatile:135–196](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/loader/src/config/entry.ts#L135-L196)

### 8.2 改代码：实际加载的是 DSH HMR 插件

base 的 hmr row 指向 `@deepseek-ai/dsh-hmr`，不能拿 vendor/hmr 当生产路径。它用 operations promise 链串行化配置/模块替换；预先 import replacement 后，registry.delete(old plugin)，等待旧 fibers.await()，再 new fiber 并等待激活。失败回滚 caches、移除已经激活的 replacements、尝试重新注册旧插件；最后 Loader.await 后 emit hmr/reload。[D base hmr](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/bundle/base/cordis.patch.yml#L28-L29)；[D HMR serial:264–280](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/src/index.ts#L264-L280)；[D module replacement:645–741](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/src/index.ts#L645-L741)

这里“等旧 Fiber”只等 Cordis 知道的 load/unload/effects。tool-fs 的注册 disposer 只删除 registry contribution，没有把每个 read body promise登记成 effect。因此单独热替换 tool-fs 不等于全局暂停所有 Agent 或等待所有 read drain。HMR 若替换影响到 AgentLoop owner，后者注册的业务 teardown 才会主动 cancel/drain。不可 reload 的模块会报告 previous code 继续运行、需要 restart，不能把所有文件修改说成无缝热替换。[D HMR reconciliation:399–401,1008–1017](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/boot/hmr/src/index.ts#L399-L401)

### 8.3 服务消失与根退出：effect ownership 提供的是清理结构

provider 的 provide disposer 先删 reflect store，再 notify 依赖它的 fibers，await dependent fiber.await，最后删除自己的 fiber.store 入口。dependent 的 epoch 失效→UNLOADING→清理 effects；provider 替换后 epoch 以新 uid 激活。`ctx.get` 是当前全局/realm ACTIVE implementation lookup；`ctx.foo` 则沿调用 ctx/shadow fiber 的依赖 snapshot 查，缺必需依赖或跨 isolate 会抛错。二者不是随意可换的别名。[D provide disposer](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/reflect.ts#L297-L335)；[D property get](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/reflect.ts#L135-L167)

Fiber 的 effect wrapper 在 setup 前就进入 owner list；重入 dispose 会等 setup 完成及其 cleanup，UNLOADING 禁止新增 effect。单个 effect 收集的 disposer 逆序串行组合；但 Fiber._unload 对清空后的顶层 disposer 使用 Promise.all，并非整个插件树严格全局 LIFO。失败逐个记录后继续，最后 store=undefined。泛用 Fiber drain 没有神奇扫描所有 JS promise 的能力。[D effect:418–560](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L418-L560)；[D unload:675–695](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/fiber.ts#L675-L695)

而 AgentLoop 的业务 disposer 明确顺序是：abort setup→等 publication→`machine.cancel({kind:'disposed'})`→`await machine.whenIdle()`→scope.dispose→handle.close（drain Session writes）→从 agent/session registry detach→释放 bookkeeping。它把“正在执行的工具与日志都收尾”变成自己可等待的承诺。launcher SIGINT/SIGTERM 则调用 memoized shutdown，正常路径 await 根 fiber.dispose 再释放 proxy；但这是有界优雅退出：默认 5 秒期限或第二个 interrupt 会 forceExit，不能保证任意不合作的插件无限 drain。[D bounded shutdown:3–4,52–75](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/apps/cli/src/process-shutdown.ts#L3-L75)这是 DSH 加在 Cordis 上的 Agent 生命周期，不应署名为 Cordis 原生能力。[D Agent teardown:540–590](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/index.ts#L540-L590)；[D profile shutdown:281–310](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/apps/cli/src/profile-boot.ts#L281-L310)

## 9. 不把独立 Cordis C 的新保证套进 D

C 的 event implementation 走 `_resolve()`；waterfall 为每个 listener 创建 next，并显式拒绝重复 next，最终 inner() 无参。D vendor 的 waterfall 是共享 next/shift 数组，直接 cb(...args)，没有这个重复调用保护。本文第 7 节刻意展示 D 原码；不能引用 C 的测试或 README 宣称 D 已有 exactly-once next。[C events:125–139](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L125-L139)

C 的 traceable 也显式拆 `defSite/useSite` 并暴露 symbols.caller；D 的对应片段是另一实现，普通 Service strip shadow/noShadow保留 shadow。本文解释 caller、receiver 是调用方/事件路由角色，不声称 D 有 C 的全部 caller symbol 行为。[C utils:161–175](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/utils.ts#L161-L175)；[D utils:165–199](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/cordis/src/utils.ts#L165-L199)

## 10. 覆盖的分支和仍需运行才知道的事

本链覆盖了：依赖未就绪/恢复、更换 provider；Config 缺省/无效/不支持 async validator；Web disabled host tool、preset scoped tool、旧 generation retain；global 与 scoped hooks；native read 路径、PTC collapse 在 prepare 前拒绝直呼的分支；gate allow/deny/ask/cancel、body 前/中取消；文件缺失、非 regular、small/stream；单 row 更新、volatile update、模块 HMR、replacement rollback、Agent dispose 与根退出。

尚未通过运行确认：这台应用实际 profile 的用户 overlays、被选中的 preset/model、Node module-loader 内部 API版本、某个第三方 plugin 是否遵守协作取消，以及真实 HMR文件 watcher命中哪些 accepted/declined模块。静态代码能证明“这些路径如何处理”，不能替代部署现场的配置 dump、生命周期日志或 race 测试结果。

整条链的核心是：启动声明先生成 provider/consumer Fibers；Service proxy 把注册 effect 归还调用方；DSH scope 把 standing preset 能力投影给 Agent；每次 prompt/hook/body 在各自时点读取注册库；退出时依赖/effect 做结构性回收，业务 owner 另行负责 cancel、idle、日志 drain。没有一个名为“Cordis Agent”的隐藏执行器替它们完成这些工作。
