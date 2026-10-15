# Cordis 上游核心生命周期：实现与提交链

## 阅读范围与证据口径

本章把 Cordis 本身作为独立研究对象，而不是 DeepSeek Harness 的附录。分析基线是 [cordiverse/cordis](https://github.com/cordiverse/cordis) 的固定提交 `9aa1415af032f9a8f48253e7138a518da0dc7ed0`，完整仓库从初始提交到该 HEAD 共 600 个可达提交。主要沿 `packages/core/src/{context,reflect,service,registry,fiber,events,utils,logger}.ts` 的实际父差异追踪；2024–2026 的核心重构和故障修复为主，2022–2023 仅确认祖先存在，不声称逐条审计早期所有实现。

- 下文的“提交明确内容”仅采用 commit message、代码注释和实际 diff 能证明的内容。没有 issue/PR 讨论原文时，不补写作者心理或产品动机。
- “失败反例 / 根因 / 取舍 / 残余”是基于父版本与 HEAD 的静态分析；仓库测试是已阅读的验收设计，本次没有执行测试、第三方代码、安装或性能基准。
- 每个 `C-…` 引用在文末给出完整 commit SHA、第一父 SHA、原始标题和提交链接。`HEAD` 源码及测试引用固定到完整 SHA 和行范围，不随默认分支漂移。
- Loader 配置树、移动 isolate 的完整七步协议及 HMR 模块缓存算法另章负责；本章只覆盖其与核心 binding、fiber、事件的边界。这里不提出 Solaris 推荐架构或优先级。

## 核心模型先读

当前实现不能仅概括为“一个可热重载 DI 容器”。它同时维护几类独立身份：

1. **Context**：原型派生的访问视图；`extend()` 保留属性描述符，`isolate()` 派生 name→symbol 表，`intercept()` 派生 metadata 表。创建视图本身不会新建 fiber。[packages/core/src/context.ts:36–77](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/context.ts#L36-L77)
2. **Runtime**：以规范化 callback 的函数身份作 Map key，同一函数可挂载多个 fiber；对象插件的 key 是 `.apply`。[packages/core/src/registry.ts:144–170](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L144-L170) [packages/core/src/registry.ts:193–212](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L193-L212)
3. **Fiber**：一次插件挂载的可重复 load/unload 生命周期。`uid` 标记挂载，`_revision` 标记显式 restart，`inertia` 串接当前过渡，`config` 保存原始输入。[packages/core/src/fiber.ts:103–129](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L103-L129) [packages/core/src/fiber.ts:382–441](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L382-L441) [packages/core/src/fiber.ts:480–515](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L480-L515)
4. **Impl / binding**：一次 `provide()` 注册产生的服务实现，独立 `uid`、实际 `isolate` slot、provider `ctx`、`dependents` 集合；同一 fiber 重复提供同名服务仍是不同 binding。[packages/core/src/reflect.ts:54–64](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L54-L64) [packages/core/src/reflect.ts:192–227](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L192-L227)
5. **当前候选依赖与已提交依赖**：`_store` 会随可用性变化；`committed` 是该 load 的依赖快照；`provisions` 是该 fiber 自己提供的服务集合。只在 load/cleanup 边界切换引用。[packages/core/src/fiber.ts:368–393](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L368-L393) [packages/core/src/fiber.ts:413–478](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L413-L478)
6. **Effect 与事件注册**：effect 是可组合的资源所有权单元；一般事件 listener、mixin、service provision、子插件 dispose 都归入 fiber 的 effects。一个 effect 内有顺序，多个 sibling effects 不自动串行。[packages/core/src/fiber.ts:272–337](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L272-L337) [packages/core/src/events.ts:142–182](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L142-L182)
7. **Definition site / use site / caller**：服务方法的依赖权限来自定义位置，副作用及 intercept 使用消费位置；caller 是额外元数据，不能用一个 `ctx` 地址替代三者。[packages/core/src/utils.ts:144–224](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/utils.ts#L144-L224)

## K01. Context 的派生与 isolation：共享根资源，改变局部视图

**提交链。** [C-a763e1c](https://github.com/cordiverse/cordis/commit/a763e1c87c40da112a44ba8cee86cd0b55df0d57) 将旧 `Context.shadow` / 字符串 realm 机制改为 `Context.isolate` 和显式 symbol label；[C-667a899](https://github.com/cordiverse/cordis/commit/667a899ade3a81af9a5e70a23fb58546c2002faf) 把注入检查收束进 proxy get 的 `internal/get` waterfall；最新 [C-9aa1415](https://github.com/cordiverse/cordis/commit/9aa1415af032f9a8f48253e7138a518da0dc7ed0) 将 `ctx.root` 移为 `ctx[Context.root]`。

**失败反例与根因。** 把“相同服务名”当作唯一身份，两个子树的 `foo` 会互相覆盖；把派生 context 当深拷贝，又会割断共享 registry、fiber 和动态可见性。旧 isolate API 还把字符串 label 到 symbol 的映射藏在全局 realms 表，不能直接表达“两个视图显式共享同一个 realm token”。这是根据父差异归纳的机制需求，并非提交正文对所有旧行为的缺陷声明。

**父差异与 HEAD。** `a763e1c` 删除服务描述符里的 `key` 及 `realms`，查找统一经 context 的 name→symbol 表；`isolate(name, label?)` 对父表 `Object.create`，仅覆盖该 name，未给 label 就新建 symbol。HEAD 的 `extend()` 不只是 `Object.assign`：逐个 own key 复制 descriptor，并保留 shadow；`locate()` 向祖先 fiber 查找时在 isolation 边界停止。[packages/core/src/context.ts:55–77](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/context.ts#L55-L77) [packages/core/src/reflect.ts:66–81](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L66-L81)

**测试。** `isolated context`、`shared label`、`isolated event` 在 [packages/core/tests/isolate.spec.ts:56–172](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/isolate.spec.ts#L56-L172)；同一 fiber 在两个 realm 提供相同 name、不得泄漏到外层，见 [packages/core/tests/isolate.spec.ts:7–54](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/isolate.spec.ts#L7-L54)。测试体现的是视图及 ownership 规则，不等于进程或安全沙箱隔离。

**可复用部分 / 条件 / 取舍。** prototype-linked overlay 将“继承默认值 + 局部覆盖”编码为对象结构，symbol 用作显式共享身份；前提是所有服务解析及通知都使用同一 realm 语义。代价是原型、proxy、shadow、fiber lineage 要共同推理，浅复制任一表都会改变行为。

**残余与边界。** `get(name, strict)` 直接查询实时 store，与受 inject 约束的属性访问并非相同 API；root 访问也有特例。`Context.isolate` 不是权限安全边界，用户代码仍持有可调用对象及根引用。最新 root-symbol 变更只证明名称空间迁移，不能把它当作 provider-disposal 屏障的引入提交。

## K02. `provide` 与 `set` 分离，依赖声明不再包含 optional 生命周期

**提交链。** [C-5b922fe](https://github.com/cordiverse/cordis/commit/5b922feb256af596cc4c91a5656cbbc576bff6d5) 明确区分 set/provide；[C-b4b5501](https://github.com/cordiverse/cordis/commit/b4b5501b18b614b520cd60ac6e2d2a52d9f160a3) 删除 optional inject 语义。严格 getter 的前身见 [C-667a899](https://github.com/cordiverse/cordis/commit/667a899ade3a81af9a5e70a23fb58546c2002faf)。

**失败反例与根因。** 若“赋值”和“取得注册所有权”是同一操作，暂时置空、替换值、重复注册和释放注册之间的区别难以保持。optional dependency 则允许插件存活而服务自由消失，使“代码可读到该服务”和“该 load 被服务生命周期保护”变成两套规则。

**父差异。** `5b922fe` 前 `set()` 负责声明、覆盖检测、注册 disposer 和发服务事件；该提交把 ownership 移到 `provide()` effect，`set()` 只改已有 Impl.value。`b4b5501` 删除 `{required, config}` 包装、required 检查分支、optional fallback getter；inject 字典值现在是 metadata，数组项目归一化为 `null`。标题明确说删除 optional，不可继续把 `inject: { foo: false }` 解读为旧版 optional contract。

**HEAD。** `provide()` 拒绝占用已有 slot；`set()` 需要已有 binding 且 provider fiber 必须等于写入者 fiber。`_refresh()` 对所有 inject key 要求可用 Impl；property get 找到声明但没有 committed Impl 时抛 inactive-context 错误。[packages/core/src/reflect.ts:179–227](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L179-L227) [packages/core/src/reflect.ts:93–110](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L93-L110) [packages/core/src/fiber.ts:368–393](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L368-L393) [packages/core/src/registry.ts:11–59](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L11-L59)

**服务初始化并不等于 constructor 注册完成。** Service 构造器先 provide 自己；Fiber 执行 class plugin 时先 new、运行 initHooks，再执行 Service.init，并等待其返回的 effect/Promise 完成才进入 ACTIVE。严格 `_getImpl` 只接受 owning fiber ACTIVE 的 binding，所以消费者不会在 provider async init 尚未完成时自动启动。`_checkImpl` 还可同步调用 Impl.check（Service.check），false 或 throw 会从候选依赖中移除；异常记到 provider logger。它不是健康检查轮询，也不是异步 readiness Promise。[packages/core/src/service.ts:20–36](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/service.ts#L20-L36) [packages/core/src/fiber.ts:139–153](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L139-L153) [packages/core/src/fiber.ts:368–379](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L368-L379) [packages/core/src/reflect.ts:171–177](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L171-L177)。下面 pending inject 测试验证 init gate；当前核心 tests 中未找到 Service.check 的专门用例，不声称其所有异常组合有回归覆盖。

**测试。** access check 覆盖未 provide 写入、重复注册、允许已注册后 set；service inject leak 覆盖 dispose 后仍保存 ctx 不能继续读旧服务。[packages/core/tests/reflect.spec.ts:12–65](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/reflect.spec.ts#L12-L65) `pending inject` 与多依赖见 [packages/core/tests/service.spec.ts:7–35](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service.spec.ts#L7-L35) [packages/core/tests/service.spec.ts:128–190](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service.spec.ts#L128-L190)。

**可复用部分 / 条件 / 取舍。** ownership 与 value mutation 分开，可以精确定位哪一个 registration 应撤销；required 集合使激活条件和保留依赖的边统一。代价是旧 optional API 迁移，临时可选能力不能继续靠同一个声明位表达。

**残余。** `set()` 修改 Impl.value，并不分配新 uid，也不主动 notify；已经 committed 的引用指向同一 Impl，所以这不是“服务代次替换”。静态源码不能支持“每次赋值自动重启消费者”的说法。`get()` 等显式旁路不会自动新增 dependency edge。

## K03. 从 cleanup 的旧服务快照，到“等待 notify 返回的消费者”

**提交链。** [C-776367f](https://github.com/cordiverse/cordis/commit/776367f45696974a65db8785e46f1e8c7ed77263) 明确提出 cached service store for disposition；[C-3315005](https://github.com/cordiverse/cordis/commit/3315005cc6d2a1a98c01012167e75566d9837a9c) 让 provider 具备 self access 并等待被 notify 的消费者；[C-9e09d74](https://github.com/cordiverse/cordis/commit/9e09d745cb6fca10823074922ffd5ce4d8e5d7ff) 去掉“只有 ACTIVE 时才通知并等待”的条件，并从 `Promise.all` 改为 `Promise.allSettled`。

**失败反例。** consumer 的异步清理在 provider 已从全局 store 删除后才执行，若读取实时 store 会拿不到旧服务，或误读已经注册的新服务。provider 自己清理时同样可能仍需要自己提供的服务。另一个窗口是 provider 已离开 ACTIVE 才运行 provision disposer，旧条件使依赖清理等待完全跳过。

**父差异。** `776367f` 在 load 时保存依赖 store，getter 先用 cached 值，unload 完成后才清空。`3315005` 将自有 provision 放进 fiber.store，删除全局 slot 后先 notify 并等待，最后才删本地 store。`9e09d74` 无条件 notify，消费者失败也等待全部 settled。上述三步逐步增强的是快照可访问性和 binding disposer 的完成条件。

**HEAD 继承与替换。** 此前混用的 `store` 已被 K04 的 `committed` 与 `provisions` 替换；HEAD getter 的 `locate()` 先找 committed dependency、再看同 realm own provision；真正清空 committed 发生在所有 cleanup 返回之后。[packages/core/src/reflect.ts:66–81](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L66-L81) [packages/core/src/fiber.ts:413–418](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L413-L418) [packages/core/src/fiber.ts:463–477](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L463-L477)

**测试。** 当前版本 `compare snapshot` 检查卸载/重挂后 hook 注册快照恢复，它并不是旧服务值的断言，[packages/core/tests/service.spec.ts:109–127](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service.spec.ts#L109-L127)；旧 binding cleanup 仍读取 v1、新 load 才读取 v2 的实际值断言，以及两代完成条件分离，见 [packages/core/tests/service-dispose.spec.ts:355–383](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L355-L383)。不能把这些 HEAD 测试倒投为旧提交当年的全部保障。

**代价 / 残余。** 保留旧对象意味着资源寿命长于服务在实时 store 中的可见期；它是必要的分离，但缓存对象不等于底层 socket/file/listener 仍活着。2025 的算法仍扫描 registry 返回 fibers；consumer 若已从 registry 移除会漏掉，且 provider 的其它 sibling effects 可以已经关闭资源。这正是下一节的独立修复，不能用此处“await dependents”标题宣称已解决。

## K04. 全 provider 屏障与 per-binding 依赖图：2026-10-14 的实质性变化

**提交与作者明确内容。** [C-9cad5e8](https://github.com/cordiverse/cordis/commit/9cad5e8e03ac718c2033ed0f17a744735daac152) 的提交正文依次列出“provider 在 dependents unloaded 后 dispose”“按 service binding 追踪 dependents”“拆分 committed dependencies 与 own provisions”“从 provisions 派生 provider dependents”。这些是一个压平后的 PR 提交记录的修改项，不应杜撰为四个独立可访问的历史提交。

### K04.1 失败反例：等待 service disposer 结束，仍可能提前关资源

父版本 `_unload()` 立即对全部 sibling disposers 开始 `Promise.all`。provider 的 service withdrawal 虽在等待 consumer cleanup，另一个 effect 却已经 close 文件、移除 listener 或关闭连接。因此 consumer 最后一次 `ctx.foo.read()` 可以读到旧对象、但对象已经 closed。root 同时卸载多个子插件时，consumer 先从 runtime.fibers 移除，后续 notify 扫描还会遗漏它。

**父差异与 HEAD 修复。** provider `_unload()` 一开始循环检查全部 own `provisions` 的 dependents，等到每个集合为空才启动自身任意 effect。consumer `_reload()` 在执行插件前把 committed 依赖登记进 Impl.dependents；consumer 清理所有 effects 后才删登记，并唤醒 binding withdrawal 和 provider barrier。[packages/core/src/fiber.ts:413–478](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L413-L478)

**验收设计。** [packages/core/tests/service-dispose.spec.ts:95–129](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L95-L129) 对 provider/root/provider-first/consumer-first/restart 五种入口，延迟 consumer cleanup、先验证资源没关，再放行并断言“consumer read: open → provider closed”。[packages/core/tests/service-dispose.spec.ts:48–70](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L48-L70) 专门覆盖 consumer 已离开 registry 的情形；[packages/core/tests/service-dispose.spec.ts:199–212](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L199-L212) 检查最后一次 consumer event 仍能被 provider listener 收到。

### K04.2 为什么必须是 binding，而不是 provider fiber

**失败反例。** 同一个 provider 提供 foo/bar，撤销 foo 不该等 unrelated bar consumer。相反，同一 provider 撤销 foo(v1) 后立刻提供 foo(v2)，依赖 epoch 若只串 provider.uid，版本替换看起来没有变化；而 `await consumer.await()` 又可能错误等到 v2 的新初始化完成。

**父差异。** 新增 Impl.uid、自有 dependents、release；epoch 从 `impl.fiber.uid` 改为 `impl.uid`。withdraw 先从实际 slot 删除旧 Impl，notify 将新 load 切走，再仅等该旧 binding 的 dependents；不再使用 notify 返回 registry 的 fibers。[packages/core/src/reflect.ts:192–227](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L192-L227) [packages/core/src/fiber.ts:382–393](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L382-L393)

**测试。** 单独撤销 foo 不等 bar，[packages/core/tests/service-dispose.spec.ts:73–93](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L73-L93)；旧 binding cleanup 完成即可退出，不等新 setup gate，[packages/core/tests/service-dispose.spec.ts:355–383](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L355-L383)；consumer 初始化中同 provider 换 binding，期待 `[1,-1,2,-2]`，[packages/core/tests/service-dispose.spec.ts:418–443](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L418-L443)。provider disposal 同时等待 current 与已经 withdrawn 的 binding，[packages/core/tests/service-dispose.spec.ts:386–416](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L386-L416)。

### K04.3 为什么把 committed 与 own provisions 拆开

**失败反例。** consumer inject 外层 foo，同时在另一个 realm provide foo。若都写 `fiber.store.foo`，新 provision 覆盖旧 dependency，cleanup 无法 release 正确 provider；同名多 realm 会互相覆写，自有服务查找也可能越界。

**HEAD。** committed 是按依赖 name 的当前 load 快照；provisions 是 Set，可含同名多个 realm。`locate()` 使用 definition-site realm 匹配 own provision，且不把它覆盖进 committed。[packages/core/src/reflect.ts:66–81](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L66-L81) [packages/core/src/fiber.ts:103–121](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L103-L121) [packages/core/src/fiber.ts:413–418](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L413-L418)

**测试。** [packages/core/tests/isolate.spec.ts:7–54](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/isolate.spec.ts#L7-L54) 检查注入视图和自有 realm 分开；[packages/core/tests/service-dispose.spec.ts:30–46](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L30-L46) 对 consumer/provider/root 三种卸载确认不会遗漏 release；[packages/core/tests/shadow.spec.ts:5–28](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/shadow.spec.ts#L5-L28) 同名自有 provision 的 definition-site 路由；[packages/core/tests/service-dispose.spec.ts:323–353](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L323-L353) 同名不同 realm 的资源保留与通知。

### K04.4 保障、并发与不应扩大的结论

**测试实质。** 传递依赖 A→B→C 在 C 清理后 B 才读 A 并退出，[packages/core/tests/service-dispose.spec.ts:131–154](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L131-L154)；in-flight setup 以及 setup failure rollback 期间依赖仍保留，[packages/core/tests/service-dispose.spec.ts:156–182](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L156-L182)；cleanup 抛错仍 release upstream，[packages/core/tests/service-dispose.spec.ts:184–197](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L184-L197)。无关 provider 和 consumer 自己的 sibling effects 继续并发，[packages/core/tests/service-dispose.spec.ts:214–236](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L214-L236)。显式 inject 父服务的 child 也参与 barrier，[packages/core/tests/service-dispose.spec.ts:307–321](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L307-L321)。

**可复用部分 / 条件。** 把资源的“不可供新用户发现”和“可以物理销毁”拆成两阶段，并将已提交依赖边留到 cleanup 结束。这种保证依赖准确声明/登记，而非临时扫描“现在还在运行”的对象集合。

**代价。** 额外 Set/uid 与两级唤醒、保留退休 binding、延长 shutdown 时间；dependent cleanup 永不 settle，provider 就一直等待。HEAD 无 timeout、强制回收或循环依赖检测。不同服务可能共享底层资源；binding 图仅对被登记的关系成立，不自动发现共享底层 handle。

**残余，静态待复现。** 未声明依赖的外部对象引用、`ctx.get()` 得到的实时对象并不加入 committed。child 隐式继承父自己的 provision（没有显式 inject）虽能通过 `locate()` 读取，但 `_reload()` 不为它登记该 binding 的依赖边。现有“inherited service accessible in composed effect”测试是同步 cleanup（[packages/core/tests/service-dispose.spec.ts:271–285](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L271-L285)）；它不能证明该 child 先 await gate、父 sibling effect 同时 close resource 后的读取仍安全。相对地，祖先**已 inject** 的依赖受祖先 cleanup 等待 child 的结构保留，已有专测 [packages/core/tests/service-dispose.spec.ts:287–305](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L287-L305)。这些边界不否定已测试的 declared-dependency 屏障，也不能被扩大成“所有持有旧对象的代码均获 retain”。

## K05. isolation 移动之后，disposer 必须找实际 slot 并验证 identity

**提交明确内容。** [C-147e4f2](https://github.com/cordiverse/cordis/commit/147e4f2908a95f365157d9669f71f5f5e3a1e3a6) 正文明确说明：Loader isolate 第五步可把 Impl 移到新 symbol 而不重启 provider；旧 disposer 仍删除注册时捕获的 symbol，可能留下幽灵 Impl，或删除后来占用旧 slot 的另一 provider。

**最小失败反例。** A 在 slot x 注册；move 将 A 放到 y；B 占 x；A unload 若 `delete store[x]`，B 被误删、A 还留在 y，后续注册报 already registered。

**父差异与 HEAD。** Impl 增加 `isolate` 字段，move 更新字段；disposer 使用 `if (store[impl.isolate] === impl) delete ...`。状态变化通知也通过 `ctx.isolate(impl.name, impl.isolate)` 发到**实际** realm，而不是 provider context 当前显示的 realm。K04 又把 Impl.fiber 换为 Impl.ctx，但该身份检查仍在。[packages/core/src/reflect.ts:54–64](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L54-L64) [packages/core/src/reflect.ts:212–225](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L212-L225) [packages/core/src/fiber.ts:359–365](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L359-L365)

**测试。** 主要新增回归位于 Loader 的 `isolate-provide.spec.ts`，详见该提交的文件 diff；本章不重复移动计划算法。HEAD 对 binding identity 与多个 realm 的核心补测见 [packages/core/tests/service-dispose.spec.ts:323–443](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L323-L443) [packages/core/tests/isolate.spec.ts:7–54](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/isolate.spec.ts#L7-L54)。

**取舍 / 残余。** 稳定 registration identity 与可变 location 分离，避免 cleanup 使用过期 key；代价是所有 move 路径必须维护 actual slot 字段。源码注释明确 actual isolate 可能与 provider context 不同，尤其 blocked move；任何仅按 context 推断实际位置的代码都不能自动获得此保证。身份 compare-and-delete 只保护此 slot，不代表整次配置迁移事务化。

## K06. 注册时捕获 id；“已经移出集合”不等于“已经 dispose”

**提交链。** [C-957e74d](https://github.com/cordiverse/cordis/commit/957e74d9ade9da0f6e51c3f43830a38392858ab4) 修复 outer context disposal 的幂等标记；[C-566aee7](https://github.com/cordiverse/cordis/commit/566aee7fed39de9ed2be0754cb6e2fd0c4c835b2) 修复 `DisposableList` 延后读取可变 `this.sn`；[C-fd96b0a](https://github.com/cordiverse/cordis/commit/fd96b0a14559473cebce2a563e5b00b3ee0a5a90) 以相同方式修复 logger exporter。

**失败反例。** 先注册 A，再注册 B；A 的 disposer 运行时读取最新 counter，会删 B 留 A。另一种错误是依赖 `remove(list, wrapped)` 的返回值来决定是否执行 disposer；外层已经把列表清空后，真正清理回调被误认为“已清理”而跳过。

**父差异。** `957e74d` 添加独立 disposed 布尔，先检查/置位，再移出列表并调用 original；`566aee7` 将 increment 结果保存在局部 sn；logger exporter 修复保存 id。后者还原位 shift/splice buffer，而不替换 buffer 数组，保持持有该数组者的身份一致。

**HEAD。** `DisposableList.push()` 返回闭包删除固定 sn；effect wrapper 的 runner.epoch 为一次性执行位；卸载 clear 先移除所有登记，再返回逆序数组。[packages/core/src/utils.ts:5–35](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/utils.ts#L5-L35) [packages/core/src/fiber.ts:319–336](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L319-L336) logger exporter 见 [packages/core/src/logger.ts:202–209](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/logger.ts#L202-L209)。

**测试。** `dispose by plugin`、`dispose manually` 均验证第二次 dispose 不重复调用，[packages/core/tests/dispose.spec.ts:7–35](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/dispose.spec.ts#L7-L35)；yield 嵌套 effect 只被父容器回收，[packages/core/tests/dispose.spec.ts:37–74](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/dispose.spec.ts#L37-L74)。logger 回归先注册两个 exporter、dispose 第一个后确认第二个仍收到日志，见 [packages/core/tests/logger.spec.ts:37–53](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/logger.spec.ts#L37-L53)。

**代价 / 残余。** 小成本的精确身份修复，不能替代资源之间的顺序规则。WeakMap<T,number> 以对象身份只能记住一次 value 对应的最新 registration；通常每个 wrapper 独立创建，不能从 API 推导“重复 push 完全相同 callback 再 delete(value)”会删全部 registration。该情形本次未执行。

## K07. effect 组合：局部逆序串行与 fiber sibling 并发是两种规则

**提交链。** [C-016f705](https://github.com/cordiverse/cordis/commit/016f705436ecec6738b1083db1efc0a955ffa68c) 引入 generator effect，组内当时已用 unshift 反转收集；紧随其后的 [C-61ac112](https://github.com/cordiverse/cordis/commit/61ac1121793a9300c20caa0b9c89ba9fdf5f07dd) 把 DisposableList.popAll 改为逆序返回，改变顶层列表的调用顺序；[C-da10933](https://github.com/cordiverse/cordis/commit/da109338f9931e453c0749f9ea6f7931efa1b093) 从 generator 扩至 iterable；[C-d6f04a0](https://github.com/cordiverse/cordis/commit/d6f04a042ba52d13d69beef2880fdcb55883b6fb) 统一支持 Promise/AsyncIterable。

**失败反例与根因。** resource A 先创建，B 依赖 A；若按创建顺序关闭 A→B，B 的 cleanup 读 A 会失败。若子 effect 保留在 fiber flat list，又被组合 effect yield 接管，fiber unload 可能重复 dispose 或与父顺序并行。

**父差异与 HEAD。** 返回 function 是一个 disposer；sync/async iterable 的每个 yield/return value 经过 safeCollect。effect collect 将子 wrapper 从 fiber `_disposables` 移走并记录 EffectMeta.children。一个 effect 的 disposer 对收集数组 reverse，再用 Promise.then 接续，等后创建者完成后才关先创建者；fiber `_unload()` 对 flat sibling list 仍用 Promise.all。[packages/core/src/fiber.ts:226–269](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L226-L269) [packages/core/src/fiber.ts:274–305](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L274-L305) [packages/core/src/fiber.ts:339–343](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L339-L343) [packages/core/src/fiber.ts:452–462](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L452-L462)

**测试。** [packages/core/tests/dispose.spec.ts:37–74](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/dispose.spec.ts#L37-L74) 明确验 `[3,2,1]` 和 effect tree；[packages/core/tests/dispose.spec.ts:103–121](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/dispose.spec.ts#L103-L121) 异步 yield 验 `[1,3,5,6,4,2]`；[packages/core/tests/service-dispose.spec.ts:214–236](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L214-L236) 明确不将 unrelated providers/siblings 全球串行化；composed provider effects 见 [packages/core/tests/service-dispose.spec.ts:238–269](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L238-L269)。

**可复用部分 / 条件 / 取舍。** “组合即转移 cleanup 所有权”使少量有依赖资源可以声明局部顺序，同时保留其它资源并发。代价是必须区分顶层 plugin generator（直接往 fiber flat list 收集）与 `ctx.effect(function* …)` 内部组；不能笼统说“所有 generator 都产生全局串行 teardown”。

**残余。** effect 内串行链用 `.then(dispose)`，不是 finally/allSettled；一个 disposer 同步抛错或异步 reject，后续低位 disposer 可能被跳过。外层 fiber 会 catch/log 此 effect 的错误并继续其它 siblings，但不能补跑已经从局部数组 splice 出来的剩余项。现有错误测试主要是 setup/yield error 后 rollback（[packages/core/tests/dispose.spec.ts:185–239](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/dispose.spec.ts#L185-L239)），不等于逐项验证 group cleanup 自身错误时继续。此为静态边界，未运行新反例。

## K08. Async effect：等待初始化、收集最后一次 yield、错误 observer 互不替代

**提交链。** [C-d6f04a0](https://github.com/cordiverse/cordis/commit/d6f04a042ba52d13d69beef2880fdcb55883b6fb) 初始 async effects；[C-d7fc02d](https://github.com/cordiverse/cordis/commit/d7fc02d072e09bdd5f100c1874ffe77bd40afea9) 加入 active 检查及 thenable handle；[C-78c7ca4](https://github.com/cordiverse/cordis/commit/78c7ca4bf11a64cf5589aee3cb6bb1a5e8988db3) 修复 setup reject 时清理已收集项；[C-938513b](https://github.com/cordiverse/cordis/commit/938513ba6188fbfc414d3cc8f5e283105d0e46fd) 补上 cleanup rejection 的错误 observer，并区分 disposal 等待与 outcome 查询。

**失败反例。** 初始化还在 await 时请求 dispose，不能仅清空目前已有的 disposer，否则稍后返回的资源泄漏。async generator 已发出的 next 不能被一个布尔取消；它返回后仍需收集这最后一项并回收。给初始化 Promise 添加 `.catch(dispose)` 又会产生一个新的 Promise，若 dispose 自身 reject，这个新 Promise 仍可无人观察。

**HEAD。** `_execute` 在每次 async iterator.next 前检查 runner epoch；当前已发出的 next 返回后仍 safeCollect。wrapper() 先失活，然后等待 task 再 dispose；`await wrapper` 则只等初始化并返回另一个 disposer。错误分支有 `task?.catch(dispose).catch(logger.error)`，避免清理分支无人观察。[packages/core/src/fiber.ts:243–265](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L243-L265) [packages/core/src/fiber.ts:307–336](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L307-L336)

**测试。** dispose 早于 async return，[packages/core/tests/dispose.spec.ts:76–101](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/dispose.spec.ts#L76-L101)；两个中止窗口允许已在途的 continuation 产出最后一个 disposer 后停止，[packages/core/tests/dispose.spec.ts:123–163](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/dispose.spec.ts#L123-L163)；await disposer handle 与调用 handle 的区别，[packages/core/tests/dispose.spec.ts:165–183](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/dispose.spec.ts#L165-L183)；async setup reject 和已 yield 项 rollback，[packages/core/tests/dispose.spec.ts:210–239](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/dispose.spec.ts#L210-L239)。

**取舍。** 手动迭代比 `for await` 更容易保持收集边界和 epoch 检查；可诊断树仍保留。代价是 callable+thenable 双重语义复杂：async generator yield 一个 thenable effect handle 会发生 Promise assimilation，不能假定和 sync generator yield 一样转移同一个 wrapper identity。

**残余。** epoch 检查不是 AbortSignal，不取消已经运行的网络请求或永不 settle 的 `iter.next()`；循环停止也没有调用 iterator.return()，不能依赖 generator finally 必然被关闭触发。logger 抛错仍可让 rejection 外逸；源码在 fiber disposal 注释中明确接受该结果（[packages/core/src/fiber.ts:181–190](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L181-L190)），本次未验证 logger exporter 的所有异常组合。

## K09. Fiber epoch 从依赖签名发展到显式 revision，修复 ABA 与过期失败污染

**提交链。** [C-4a526ea](https://github.com/cordiverse/cordis/commit/4a526ea5992a243076166071ffecad46e597b704) 单独表示 UNLOADING；[C-e3545f7](https://github.com/cordiverse/cordis/commit/e3545f75a735d7fa574c748e8154fc4445196dd6) 引入 version lock，后来命名为 epoch；[C-c261dd2](https://github.com/cordiverse/cordis/commit/c261dd2c13d65b1994adb1cdc10d7dba61542523) 增加 `_revision`。最新 K04 再将依赖签名从 provider uid 换成 binding uid。

**失败反例。** load(config=1) 正在 await；期间 update 2、再 update 1，依赖没换。旧 restart 先设 INACTIVE 再刷新成相同依赖签名，旧 load 看到 epoch 又与开始时相同，误判自己仍是最新。纯 restart（config 根本没变）也会丢失。另一个窗口：过期 load 最后 reject，旧 catch 无条件 `_error=reason; epoch=INACTIVE`，会把较新的目标也标失败。

**父差异。** `c261dd2`：restart 改为 revision++ 后 refresh；epoch 以 revision 开头；reload 在真正执行 callback 前再比一次 oldEpoch；catch 只有仍拥有 oldEpoch 才写 `_error/INACTIVE`，但无论是否过期都记录错误并进入需要的清理。[packages/core/src/fiber.ts:382–441](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L382-L441) [packages/core/src/fiber.ts:488–494](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L488-L494)

**HEAD 语义。** inertia 存在时只更新目标 epoch，不启动并行 load/unload；旧阶段结束再按当前目标转移；await 循环等到 inertia 真正为空。它是 latest-target 收敛，不是“每个 update 都执行一次”。

**测试。** [packages/core/tests/update.spec.ts:6–67](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/update.spec.ts#L6-L67) 验 apply `[0,1,3]`，所有 update waiter 等最新 load 结束，并跳过尚未开始的过期 load；unloading 中合并见 [packages/core/tests/update.spec.ts:69–94](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/update.spec.ts#L69-L94)；相同 config 和 ABA 见 [packages/core/tests/update.spec.ts:96–119](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/update.spec.ts#L96-L119)；过期失败清理但不打坏新目标见 [packages/core/tests/update.spec.ts:121–150](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/update.spec.ts#L121-L150)；最新失败使所有 waiter reject 见 [packages/core/tests/update.spec.ts:152–186](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/update.spec.ts#L152-L186)；旧 async generator 收集末次 yield 后停止，[packages/core/tests/update.spec.ts:188–210](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/update.spec.ts#L188-L210)；PENDING 只保留最新配置、dispose 后不加载排队配置分别见 [packages/core/tests/update.spec.ts:212–232](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/update.spec.ts#L212-L232) [packages/core/tests/update.spec.ts:259–282](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/update.spec.ts#L259-L282)。

**可复用部分 / 条件 / 取舍。** 用单调 revision 区分“值相等”和“是同一次请求”，以 target epoch 与 in-flight work 解耦；代价是调用者 await 到的是当前收敛结果，而不是它最初提交的那一个中间 config 的单独事务。

**残余。** 旧 load 的外部副作用仍可能发生，只能在返回后 cleanup；epoch 不回滚远端写操作。in-flight callback 不 settle 会拖住最新目标。`update()` listener 可有意不调用 next，从而只保存新 raw config 而不 restart，这一行为有专测 [packages/core/tests/update.spec.ts:234–257](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/update.spec.ts#L234-L257)，不能把每次 revision 或最新配置持久化等同运行体已经更换。

## K10. Awaitable wrapper 的便利不能创造第二个 Fiber 状态

**提交链。** [C-c21bb22](https://github.com/cordiverse/cordis/commit/c21bb22737eaad1185b72ac60b9619fa8971c806) 支持 `fiber = await ctx.plugin()`；[C-9d39628](https://github.com/cordiverse/cordis/commit/9d3962832000d7311968a4f06e66f1c9053b7b05) 随后将 thenable 包装改为 `Object.create(fiber)`；[C-8618a49](https://github.com/cordiverse/cordis/commit/8618a49c170948564e9f94a2b8e7bf7aa8e36cbf) 修正 runner 的 receiver；[C-752dbee](https://github.com/cordiverse/cordis/commit/752dbee9515f43f6c84c7adbb1caeaa6ecab4c0a) 进一步强制 restart/update 在 canonical fiber 上写状态。

**失败反例。** prototype wrapper 继承真实 fiber 的字段，但 `this.config = …`、`this._error = …` 会写到 wrapper 自己；registry/provider 通知仍持有真实 fiber，两个对象开始看到不同 config/state。只让 runner 读取调用者 this 可局部修复配置，但无法消除其它字段遮蔽。

**父差异。** `c21bb22` 最初在 fiber 本体设置 then，等待后删除 then 来避免 thenable 自递归；`9d39628` 将 then 放到单独 wrapper，await 回真实 fiber。`8618a49` 把 execute arrow 改为普通 function 并 `.call(this)`。`752dbee` 则在所有 restart/update 开头取 `const fiber=this.ctx.fiber`，所有 mutate 都指向真实对象。

**HEAD / 测试。** wrapper 见 [packages/core/src/registry.ts:207–212](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L207-L212)；canonical 写入见 [packages/core/src/fiber.ts:488–515](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L488-L515)。[packages/core/tests/fiber.spec.ts:204–237](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/fiber.spec.ts#L204-L237) 覆盖 wrapped update/restart，[packages/core/tests/fiber.spec.ts:238–283](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/fiber.spec.ts#L238-L283) 覆盖 injected provider reload 期间 update，不只检查 callback 入参。

**取舍 / 残余。** 同时提供立即 dispose/update 与 await activation 的 handle，不把真正 Fiber 永久变成 thenable，API 使用方便；代价是原型 wrapper 身份并不等于 canonical 对象。实现只对其内建 mutation 方法做规范化；外部直接给 wrapper 公共字段赋值仍可能制造 shadow，不能将 wrapper 视作完全透明对象。

## K11. FAILED 是稳定结果；错误报告与 await 的完成语义分开

**提交链。** [C-10194de](https://github.com/cordiverse/cordis/commit/10194debe2ed403487a11452a20296b9004a6de2) 标题明确阻止从 failed outcome 重新进入 lifecycle；[C-2ceea23](https://github.com/cordiverse/cordis/commit/2ceea231802cc23892b4ad10012c55c7dd4982d4) 让 update 返回可 await 的 Promise，且丢弃结果也有 rejection observer；[C-938513b](https://github.com/cordiverse/cordis/commit/938513ba6188fbfc414d3cc8f5e283105d0e46fd) 则把 dispose 的“等 inertia”与 `await()` 的“重抛 `_error`”拆开。

**失败反例。** 插件初始化失败后 provider availability 改变，无条件 refresh 会再次初始化同一坏配置，形成重复 side effect/重复错误；调用者触发 update 后拿到 undefined，也无法判断异步恢复何时失败。dispose 若直接 `await fiber.await()`，原有 setup failure 会再次成为 disposal rejection。

**父差异 / HEAD。** `_setEpoch` 遇 `_error` 直接返回；只有 update 清掉 `_error` 后 restart 能恢复。update 保留 waterfall result，若 listener veto 返回 undefined 就不凭空创建等待；否则 Promise.resolve(result)，附加 `catch(()=>{})` 标记已处理，同时把原 task 返回给 caller，因此显式 await 仍 reject。dispose 循环只等 inertia。[packages/core/src/fiber.ts:395–410](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L395-L410) [packages/core/src/fiber.ts:480–515](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L480-L515) [packages/core/src/fiber.ts:172–191](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L172-L191)

**测试。** failed fiber 受 dependency refresh 不重入、update 恢复、异步恢复完成、恢复/重载失败透传和 drop failure observer，见 [packages/core/tests/fiber.spec.ts:93–184](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/fiber.spec.ts#L93-L184)；cleanup error 被记录见 [packages/core/tests/fiber.spec.ts:185–203](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/fiber.spec.ts#L185-L203)。

**取舍 / 残余。** 稳定失败态避免隐式重试风暴，运维能用明确 update 表达重试；代价是仅仅重新提供依赖不会救活 FAILED，restart 本身也不清 `_error`。该策略不等于自动指数退避重试；logger 自身失败和用户写的异步监听器拒绝仍需分别理解，不能把“无 unhandled rejection”泛化到全应用。

## K12. 服务 shadow：定义位置管 DI，消费位置管 effect 与 intercept

**提交链。** [C-be7d36e](https://github.com/cordiverse/cordis/commit/be7d36ea758e83563e9bf3d3e7afe30a626853f2) 修复 callable service 的 shadow 路径和继承属性 descriptor；[C-8abd903](https://github.com/cordiverse/cordis/commit/8abd90346c539d52a5a30247de2906cc6a3d5558) 加入 direct caller 元数据；[C-4cfd19a](https://github.com/cordiverse/cordis/commit/4cfd19aa58c671c6414a4d2e235593629d5b9e82) 明确区分 def site/use site，并修复从 root 进入服务和 captured shadow 的依赖检查。K04 修正 own provisions 的 realm 查找，K13 抽出共同 locate。

**失败反例。** consumer 只声明 outer，outer 声明 inner；outer 方法内部读取 inner 应由 outer 的声明负责，但注册的事件/effect 应归调用者生命周期。若只使用 consumer ctx，会错误要求 consumer inject inner；若只使用 provider ctx，consumer 的 effect 会归错 owner。root 调 outer 又不能把 outer 的漏声明 inner 自动豁免。callable `ctx.service()` 若绕开普通属性方法 shadow，行为会与 `.method()` 不一致。

**父差异。** `be7d36e` 使用沿原型链找 descriptor，不限 own property；callable apply 也建立 shadow。`8abd903` 新增 `symbols.caller`，noShadow 服务不必保存 shadow 即可知道调用定义位置。`4cfd19a` 把 captured shadow 规范成单层 def site，将关联 `foo.bar` 路由保留在完整 ctx 上，避免扁平 `ctx['foo.bar']` 与嵌套 `ctx.foo.bar` 权限不同；root 特例依据 defSite，而不是 useSite。

**HEAD。** `createTraceable()` 清楚声明两位置注释；tracker.property 暴露 use site，caller 暴露 def site；service method/getter/setter 使用 shadow。[packages/core/src/utils.ts:144–224](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/utils.ts#L144-L224)；DI 属性 getter 用 defSite 与 `locate()`，[packages/core/src/reflect.ts:66–110](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L66-L110)。

**测试。** caller 与服务 shadow 分离，[packages/core/tests/shadow.spec.ts:31–84](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/shadow.spec.ts#L31-L84)；root 调漏 inject 的 outer 仍报错，[packages/core/tests/shadow.spec.ts:86–117](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/shadow.spec.ts#L86-L117)；captured holder 仍可查依赖且 shadow 深度为 1，[packages/core/tests/shadow.spec.ts:119–181](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/shadow.spec.ts#L119-L181)；root-defined 无 fiber 服务特例，[packages/core/tests/shadow.spec.ts:183–212](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/shadow.spec.ts#L183-L212)；noShadow/callable caller，[packages/core/tests/shadow.spec.ts:214–299](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/shadow.spec.ts#L214-L299)；通过服务创建 child plugin 不携带错误 shadow，[packages/core/tests/shadow.spec.ts:301–335](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/shadow.spec.ts#L301-L335)。

**可复用部分 / 条件 / 取舍。** 访问权限与副作用所有权分离，服务 API 可把调用点生命周期传给返回对象，而不暴露实现的所有依赖。代价是 Proxy、descriptor、call/apply 和 receiver 的一致性成本，函数/对象/继承方法必须分别测试。

**残余。** 只有具有 tracker 的值会被 traceable 包装；普通裸对象及脱离此协议的引用不会自动登记依赖或 effect。`noShadow` 是有意省略服务 shadow 的协议开关，不是“零成本同语义”优化。没有性能基准，不能依据 perf 标题量化开销收益。

## K13. Inject metadata 是底层默认值，context intercept 从外到内覆盖

**提交明确内容。** [C-7e9eb09](https://github.com/cordiverse/cordis/commit/7e9eb09bdcd7fd676afb14fdfa2df55e4ba5e258) 合并 injected metadata before context intercepts，同时把此前 resolveConfig 命名分离为 resolveIntercept，并通过 Service.metadata 标记类型。

**失败反例。** 如果在 Fiber 构造时把 inject config 写进最近层 intercept，就会覆盖外层 caller 明确提供的 intercept；继承子插件如果再 inject 同名服务，也容易把多个声明的 metadata 误合并。服务方法由 def site 声明依赖，但 intercept 来自 use site，单一表不能表达优先级。

**父差异 / HEAD。** 删除 Fiber 构造时复制 injectEntries 到 intercept 的逻辑。Service.resolveIntercept 遍历 use-site intercept 链，外→内；用共享 `locate(caller??ctx,name)` 取最近声明 fiber 的 metadata，将其插到最前，最后调用可覆写 `mergeIntercept`。默认 `Object.assign({},...values)` 是浅合并。[packages/core/src/service.ts:53–69](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/service.ts#L53-L69) [packages/core/src/reflect.ts:66–81](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L66-L81)

**测试。** [packages/core/tests/intercept.spec.ts:34–104](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/intercept.spec.ts#L34-L104) 覆盖 outer→inner 覆盖、inject 最低优先级、最近声明 wins 而非所有祖先声明合并、isolation 边界停止、def-site metadata 与 use-site intercept 合并、自定义 tags 拼接顺序 `[inject,outer,inner]`。

**取舍 / 残余。** 将实例输入配置验证与消费侧 metadata 明确分开，并让 DI 查找与 metadata 查找共用 locate，减少语义漂移。代价是 `Service.config/resolveConfig` 到 metadata/resolveIntercept 的 API 迁移，以及每次解析时遍历 overlay。默认并非深合并；数组拼接、删除语义、校验要由自定义 merge 或上层协议承担。

## K14. 事件分发：完整等待、错误汇总、键空间与诊断是独立修复

**提交链。** [C-8487fc5](https://github.com/cordiverse/cordis/commit/8487fc5514a085a7a3f26bc60da5cf633765d246) 改 parallel 为 allSettled + AggregateError；[C-29581f6](https://github.com/cordiverse/cordis/commit/29581f6d0120a41d00a28610ff8b0187274e85b2) 避免每次分发 bind；[C-1c1a10e](https://github.com/cordiverse/cordis/commit/1c1a10e37e6e08abb280f267f50917e605a5e87c) 支持 symbol 和 prototype-named events；[C-9f5e690](https://github.com/cordiverse/cordis/commit/9f5e69062995a939f5c76b8d503a4421b80a0bf3) 修复 internal/dispatch 中 parallel 的 mode；[C-1a87f46](https://github.com/cordiverse/cordis/commit/1a87f460c997f371f4b11a6c3e015181316ccfe9) 给 AggregateError 加事件名。

**失败反例。** 普通 `callbacks.map(cb=>cb())` 若早期 listener 同步 throw，后面的 listener 根本不会启动；Promise.all 又在第一个异步 reject 时提早返回，使 caller 以为所有 listener 已完成。`_hooks={}` 会把 toString/constructor 当已有 bucket；symbol 上 `.startsWith()` 抛错。最后两项虽然不改变 listener 执行，却影响观察工具是否知道真正失败的事件和模式。

**父差异 / HEAD。** map callback 包成 async 把同步 throw 纳入 rejected result；allSettled 等完全部后按 result 顺序汇总 reasons。`_resolve` 返回 thisArg/callback snapshot/name，运行用 Reflect.apply；兼容 dispatch() 仍 bind 并标 deprecated。null-prototype hooks 及 string/symbol 分支修正键空间；remove 最后 listener 时删空 bucket。[packages/core/src/events.ts:45–46](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L45-L46) [packages/core/src/events.ts:76–123](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L76-L123) [packages/core/src/events.ts:142–159](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L142-L159)

**测试。** 同步 throw 加延迟 async throw 同时存在，仍等待 settled 并得到两项 errors，[packages/core/tests/events.spec.ts:103–143](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/events.spec.ts#L103-L143)；symbol 跨 dispatch/once、`toString/constructor/__proto__` 等常见原型名及空桶释放，[packages/core/tests/events.spec.ts:18–75](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/events.spec.ts#L18-L75)。

**取舍 / 残余。** complete-and-report 适用于独立并行 listeners，但延迟至少是最慢 listener；一个永不 settle 的 listener 会使 parallel 永不返回。与此不同，emit 是同步逐个调用、遇 throw 就中止，不 await 异步结果；serial/bail 按 isBailed 条件提前停止。不能把 parallel 的异常隔离概括为所有事件都不互相影响。internal/dispatch observer 本身在 `_resolve` 同步 emit，其异常也可阻止真正事件 dispatch。[packages/core/src/events.ts:76–123](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L76-L123)

## K15. Waterfall continuation 只能使用一次，且必须属于自己的 frame

**提交。** [C-5b195b3](https://github.com/cordiverse/cordis/commit/5b195b3b90a1fffa7b59c7986a627576f542fcf8) 明确 guard waterfall continuations。

**失败反例。** middleware 调两次 next，会重复 terminal action；更隐蔽的是 terminal 保存/调用外层 next，若所有帧共享同一函数及可变 callbacks 数组，可能继续重入 terminal。异步 await 完成后再次 next 也不能获得第二次执行机会。

**父差异 / HEAD。** 原来所有 listener 共享一个 next；新 dispatch 为每个 callback 创建独立 called 位和 next 闭包，第二次调用直接 throw；terminal 单独 `inner()`，不再混入 listener 参数列表。[packages/core/src/events.ts:125–140](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L125-L140)

**测试。** 同步重复 next、terminal 调外层 frame、await 后重复、合法 nested async waterfall，各自用不同测试证明，不只 happy path；[packages/core/tests/events.spec.ts:230–293](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/events.spec.ts#L230-L293)。

**可复用部分 / 条件 / 取舍。** continuation 的所有权属于 frame，nested dispatch 有独立状态，减少 middleware 意外重复副作用。代价是原来重复调用 next 的不合规插件现在抛错；框架仍允许不调用 next 作为 veto。

**残余。** 保护范围是该通用 waterfall dispatcher。`internal/update` 的 fiber-local hooks 在 EventsService 构造器内部另有共享 `_next`/cbs.shift 链（[packages/core/src/events.ts:62–69](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L62-L69)），没有逐 local hook 的 called 位。最小静态反例：第一个 local hook 调 next，第二个 veto；第一个再次 next 可进入第三个 local hook，在尚未重复 global terminal next 时未必触发通用 guard。现有测试覆盖通用 waterfall 重入，不覆盖这一局部链；本次未执行该反例。

## K16. 特殊 `internal/update` hook 也必须属于 effect；config commit、resolve、restart 分离

**提交链。** [C-1431598](https://github.com/cordiverse/cordis/commit/143159831b23ee614523eabc007237829d9223c5) 把 config 每次 reload 重新 resolve，并拆出 `internal/commit` / `internal/config`；[C-7d0a90d](https://github.com/cordiverse/cordis/commit/7d0a90dde2cc4ed6d3c1c6294e8f4fd758eb02c4) 修复 fiber-local update hook 随 fiber dispose。

**失败反例。** 特殊 `internal/update` 注册路径跳过普通 event register，直接 `hooks.push(listener)`；每次 reload 再注册一个新 closure，旧 hook 永久保留，update 一次触发历代 handler。另一方面，构造 fiber 时只验证一次 config，会让重载使用过时的转换结果；但 raw config 的保存不应被某个处理 update 的 listener 意外阻断。

**父差异 / HEAD。** 特殊 hook 的 push 返回 remover，现在外包 `fiber.effect()`，从而进入与普通 listener 相同的所有权系统。config 原始输入保存在 fiber.config；加载执行前调用 internal/config waterfall；已 loaded update 先 resolve，internal/commit 接收 raw input，internal/update 接收 resolved input，listener 可处理并不调用 restart。[packages/core/src/events.ts:54–73](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L54-L73) [packages/core/src/fiber.ts:139–153](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L139-L153) [packages/core/src/fiber.ts:222–224](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L222-L224) [packages/core/src/fiber.ts:496–515](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L496-L515)

**测试。** 重复 reload 不累积、显式 dispose、root global listener 不随 child reload 删除，[packages/core/tests/events.spec.ts:295–351](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/events.spec.ts#L295-L351)；初始验证失败、运行中无效更新保留旧运行体、listener 收 resolved config 和保存 raw input，[packages/core/tests/fiber.spec.ts:285–374](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/fiber.spec.ts#L285-L374)。配置树/Loader 保存协议另章覆盖。

**代价 / 残余。** 特殊事件不再是例外所有权路径，但 global 与 local 的边界仍需明确。HEAD `options.prepend` 会选择 `hooks['unshift']`，而同版本 DisposableList 仅定义 push/delete/clear/iterator（[packages/core/src/events.ts:54–59](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L54-L59) [packages/core/src/utils.ts:5–40](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/utils.ts#L5-L40)）。在没有额外 prototype 修改的当前源码内，fiber-local `ctx.on('internal/update', handler, {prepend:true})` 因此具有调用不存在方法的静态风险；该目录没有此选项回归用例。本次未执行，不报告为已复现。

## K17. 服务 availability 通知与用户事件：复用 realm filter，不等同不可失败的广播

**提交链。** [C-1c4db19](https://github.com/cordiverse/cordis/commit/1c4db194e2479cc66ed378f4873bbe627a24ea14) 将 service availability 驱动收束到 ReflectService.notify；[C-542728e](https://github.com/cordiverse/cordis/commit/542728e5a30d249508911341a0c21a9e6a49f06e) 补发 internal/service 事件。后者实际父差异只有 reflect.ts 五行，没有新增测试，不能推定该提交有单独完整回归矩阵。

**失败反例与根因。** 只刷新内部 inject fibers，会让监听服务变更的外部观察者看不到可用性变化；若广播时不携带对应 realm 的 filter，同名 isolated service 的改变又会通知错误子树。相反，事件 payload 仅携带 name/value，不自动包含 lifecycle 状态，观察者不能用 value 非空独自证明 ACTIVE。

**父差异与 HEAD。** notify 先扫描所有 runtime/fiber，对声明相关 inject 且通过 filter 的 fiber 重查 Impl、refresh；然后逐 name 新建一个带 Context.filter 的上下文作为 thisArg，调用 emit('internal/service', name, _getImpl(name,false)?.value)。fiber 状态只在 ACTIVE 与 non-ACTIVE 边界变化时通知，并用 Impl.actual isolate 定位。此处 strict=false 是重要细节：provider 刚进入 UNLOADING、binding 尚未移除时，通知 payload 仍可能带旧 value。[packages/core/src/reflect.ts:230–248](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L230-L248) [packages/core/src/fiber.ts:352–365](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L352-L365)

**测试。** 普通 isolated event 按服务 realm 过滤，见 [packages/core/tests/isolate.spec.ts:153–171](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/isolate.spec.ts#L153-L171)；actual-isolate 的 internal/service 监听断言在 Loader 的 isolate-provide 测试中，K05 关联提交包含该回归。当前核心目录没有一个可替代所有 availability 转移矩阵的 internal/service 专门测试；本次不声称全部状态、reentrancy 和 observer failure 均已覆盖。

**可复用部分 / 条件 / 取舍。** 同一 filter 用于内部 service invalidation 与事件受众选择，跨 realm 语义一致；条件是使用标准 dispatcher 的 Context.filter，并明确 global listener 绕过局部 filter。notify 仍全表扫描，与依赖数量/插件数量相关，不能凭当前设计声称 O(1) 更新。

**残余，静态待复现。** emit 是同步 fail-fast，internal/status、internal/service observer 的 throw 可能中断调用者；新 provide 先写 store/provisions，再 notify，最后才返回 disposer，因此不能把整个 registration 说成遇 observer throw 自动事务回滚。[packages/core/src/reflect.ts:203–227](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/reflect.ts#L203-L227) [packages/core/src/events.ts:104–107](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts#L104-L107) 本次仅静态确认顺序与缺少局部 rollback，未执行重入或抛错反例。

## 跨案例的客观结论

- `uid`、binding uid、revision、actual isolate、wrapper/canonical fiber 是不同维度，多个修复都来自误把两个维度当一个身份。
- await 有多种含义：effect 初始化、资源 cleanup、fiber 收敛、最新配置更新、旧 binding 撤销。它们不应互换；尤其 `await notify-returned fiber` 曾经错误涵盖下一代 load、却遗漏已离 registry 的旧 cleanup。
- 生命周期安全由“登记时拥有资源、load 时提交依赖、cleanup 后释放依赖、真实注册 identity 注销”拼起来，不由某一个 Promise.all 保证。
- 局部序列化与全局并发是有意共存的：effect group 的依赖顺序、fiber 的 sibling 并发、provider 的依赖屏障分别解决不同问题。
- 事件语义必须按 API 区分：parallel 完整等待并汇总；emit 同步 fail-fast；serial/bail 可提前结束；waterfall 是单次 continuation；internal/update 还有 local/global 双层链。
- 上述实现亮点的成立条件是遵循 Cordis 的注册/注入/副作用协议。裸 Promise、外部对象引用、自己手动关底层资源、未声明共享资源不自动进入该生命周期图。

## 覆盖与遗漏清单

### 已追到父差异及 HEAD 的主链

- Context prototype overlay、symbol isolation、root symbol 迁移
- provide/set 所有权分离、strict inject、optional 注入语义移除
- cleanup 缓存/self-access → notify 等待 → per-binding dependents → provider 全 effects 屏障
- Impl move 后 identity-safe unregister 与 actual-isolate 通知
- DisposableList/logger exporter registration id；独立 dispose 标记
- generator/iterable/async effects、组合 ownership、thenable disposer、中止及 rejection 分支
- UNLOADING/inertia/epoch、显式 revision、ABA、过期失败、最新 update waiter
- awaitable wrapper 与 canonical Fiber mutation
- failed outcome 稳定、update 恢复和显式 await 错误
- callable/继承属性/shadow/def site/use site/caller；metadata intercept 优先级
- parallel allSettled/AggregateError、symbol/prototype key、dispatch metadata、waterfall guard、update hook 生命周期、service availability/filter 通知

### 已阅读但不能宣称运行验证

本章引用的核心测试和关键 Loader isolate 提交 diff；没有执行 Vitest、类型检查、coverage、真实应用 teardown、GC/leak 或性能基准。测试名称和断言只说明仓库试图固定的 contract，不能自动证明当前依赖环境下全绿。

### 范围外或仍未闭合

- 2022–2023 原始 State/fork/reusable 历史，以及所有中间版本的逐 commit 复现；本章不称 600 个 commit 每条都精读。
- Loader 的配置树事务性、include/watch/file I/O、resolve 标准、HMR/Node module cache 的详细链，另章负责。
- 类型体操、完整 decorators 历史、logger 所有 exporter/format 行为、CLI/daemon/Timer 各包不是本章主块。
- 静态残余：未声明/隐式 own-provision 关系的异步资源保留、循环/挂起 cleanup 无 timeout、effect-group cleanup 错误后的剩余项、未关闭 iterator、local-update continuation/prepend 分支。没有声称这些均已在本次实测出现。
- 本章不对 DSH vendor 做补丁建议。版本差异只作为事实：上游 K04 的新屏障不能被当作 DSH 固定基线已具备的行为；DSH 事实另见 [DSH 生命周期研究](../deepseek-harness/cordis-lifecycle-and-reload.md)。

## 提交证据账本

以下条目都核对过指定提交相对第一父的相关源码差异；对于一条提交同时涉及多个包，只在正文涉及的核心范围使用结论。短引用仅为正文可读性；完整 SHA 和 parent 保留在这里。

### C-a763e1c

- Commit: [`a763e1c87c40da112a44ba8cee86cd0b55df0d57`](https://github.com/cordiverse/cordis/commit/a763e1c87c40da112a44ba8cee86cd0b55df0d57)
- 第一父: `0041327fee6654e842a8097e56c76e12792e4f7f`
- 作者日期: 2024-02-23T02:36:12+08:00
- 原始标题: feat(core): support `Context.isolate` for service isolation

### C-667a899

- Commit: [`667a899ade3a81af9a5e70a23fb58546c2002faf`](https://github.com/cordiverse/cordis/commit/667a899ade3a81af9a5e70a23fb58546c2002faf)
- 第一父: `7bb51bf4159aaa46efcacd01411c471c422f417d`
- 作者日期: 2025-04-03T02:01:46+08:00
- 原始标题: feat: rework inject checker

### C-9aa1415

- Commit: [`9aa1415af032f9a8f48253e7138a518da0dc7ed0`](https://github.com/cordiverse/cordis/commit/9aa1415af032f9a8f48253e7138a518da0dc7ed0)
- 第一父: `7e9eb09bdcd7fd676afb14fdfa2df55e4ba5e258`
- 作者日期: 2026-10-14T22:11:26+08:00
- 原始标题: refactor(core): move `ctx.root` to `ctx[Context.root]` (#207)

### C-5b922fe

- Commit: [`5b922feb256af596cc4c91a5656cbbc576bff6d5`](https://github.com/cordiverse/cordis/commit/5b922feb256af596cc4c91a5656cbbc576bff6d5)
- 第一父: `39c274021a3d4b3f3fbadee9f3c96ef7c788590b`
- 作者日期: 2025-04-03T14:16:31+08:00
- 原始标题: feat: set / provide semantics

### C-b4b5501

- Commit: [`b4b5501b18b614b520cd60ac6e2d2a52d9f160a3`](https://github.com/cordiverse/cordis/commit/b4b5501b18b614b520cd60ac6e2d2a52d9f160a3)
- 第一父: `bd6e229dccfe8c6c96f9aac2c1951d848b031e9a`
- 作者日期: 2026-05-12T00:12:36+08:00
- 原始标题: feat(core): remove optional inject semantics

### C-776367f

- Commit: [`776367f45696974a65db8785e46f1e8c7ed77263`](https://github.com/cordiverse/cordis/commit/776367f45696974a65db8785e46f1e8c7ed77263)
- 第一父: `4f3b0644aa7bf81f2a8e3827f297c464ab0d2b74`
- 作者日期: 2025-03-28T04:31:13+08:00
- 原始标题: feat: cached service store for disposition

### C-3315005

- Commit: [`3315005cc6d2a1a98c01012167e75566d9837a9c`](https://github.com/cordiverse/cordis/commit/3315005cc6d2a1a98c01012167e75566d9837a9c)
- 第一父: `ad609abc1f7a23c0f6fb507c2f600ee2654a0f5f`
- 作者日期: 2025-05-31T00:58:22+08:00
- 原始标题: fix: allow service self access

### C-9e09d74

- Commit: [`9e09d745cb6fca10823074922ffd5ce4d8e5d7ff`](https://github.com/cordiverse/cordis/commit/9e09d745cb6fca10823074922ffd5ce4d8e5d7ff)
- 第一父: `4c7f8d3a877e3f762ccc5567f21a393eef05faf6`
- 作者日期: 2025-06-01T00:08:47+08:00
- 原始标题: fix: service always await for dep dispose

### C-9cad5e8

- Commit: [`9cad5e8e03ac718c2033ed0f17a744735daac152`](https://github.com/cordiverse/cordis/commit/9cad5e8e03ac718c2033ed0f17a744735daac152)
- 第一父: `fabd555a087ee51252518c4a424792809c20b76a`
- 作者日期: 2026-10-14T01:51:00+08:00
- 原始标题: fix(core): dispose providers after their dependents (#196)

### C-147e4f2

- Commit: [`147e4f2908a95f365157d9669f71f5f5e3a1e3a6`](https://github.com/cordiverse/cordis/commit/147e4f2908a95f365157d9669f71f5f5e3a1e3a6)
- 第一父: `3cef027bba5bd65dcefa413c156e238d89cd056c`
- 作者日期: 2026-10-13T17:50:42+08:00
- 原始标题: fix(core): unregister a service impl after an isolate move (#191)

### C-957e74d

- Commit: [`957e74d9ade9da0f6e51c3f43830a38392858ab4`](https://github.com/cordiverse/cordis/commit/957e74d9ade9da0f6e51c3f43830a38392858ab4)
- 第一父: `fd408a422375972b4ff02a9647063919d055b133`
- 作者日期: 2024-02-07T23:36:04+08:00
- 原始标题: fix(core): fix effect disposal from outer context, fix #8

### C-566aee7

- Commit: [`566aee7fed39de9ed2be0754cb6e2fd0c4c835b2`](https://github.com/cordiverse/cordis/commit/566aee7fed39de9ed2be0754cb6e2fd0c4c835b2)
- 第一父: `b37c507a122c40877cd1bd9eb1d4f939bd7c047f`
- 作者日期: 2025-03-23T01:35:27Z
- 原始标题: fix: DisposableList using `this.sn` in callback is not safe (#22)

### C-fd96b0a

- Commit: [`fd96b0a14559473cebce2a563e5b00b3ee0a5a90`](https://github.com/cordiverse/cordis/commit/fd96b0a14559473cebce2a563e5b00b3ee0a5a90)
- 第一父: `eb5604dd8bd82267230c8c8d7e5e383f14e3bad6`
- 作者日期: 2026-08-06T17:53:55+08:00
- 原始标题: fix(core): logger exporter dispose (#36)

### C-016f705

- Commit: [`016f705436ecec6738b1083db1efc0a955ffa68c`](https://github.com/cordiverse/cordis/commit/016f705436ecec6738b1083db1efc0a955ffa68c)
- 第一父: `3d8218446d30795697ee81cdf021062cbefe7c87`
- 作者日期: 2024-11-09T12:54:42+08:00
- 原始标题: feat: support generator effect

### C-61ac112

- Commit: [`61ac1121793a9300c20caa0b9c89ba9fdf5f07dd`](https://github.com/cordiverse/cordis/commit/61ac1121793a9300c20caa0b9c89ba9fdf5f07dd)
- 第一父: `016f705436ecec6738b1083db1efc0a955ffa68c`
- 作者日期: 2024-11-09T12:54:51+08:00
- 原始标题: feat: dispose in reverse order

### C-da10933

- Commit: [`da109338f9931e453c0749f9ea6f7931efa1b093`](https://github.com/cordiverse/cordis/commit/da109338f9931e453c0749f9ea6f7931efa1b093)
- 第一父: `1221aae6a5f5b94a93c2c02a98ac9fa13324d924`
- 作者日期: 2024-11-30T23:23:53+08:00
- 原始标题: feat: support effect returning iterable of disposables

### C-d6f04a0

- Commit: [`d6f04a042ba52d13d69beef2880fdcb55883b6fb`](https://github.com/cordiverse/cordis/commit/d6f04a042ba52d13d69beef2880fdcb55883b6fb)
- 第一父: `aca788a1c8fc4b9601b942b76f679baefcf0dda3`
- 作者日期: 2025-03-26T03:40:34+08:00
- 原始标题: feat: initial support for async effects

### C-d7fc02d

- Commit: [`d7fc02d072e09bdd5f100c1874ffe77bd40afea9`](https://github.com/cordiverse/cordis/commit/d7fc02d072e09bdd5f100c1874ffe77bd40afea9)
- 第一父: `d6f04a042ba52d13d69beef2880fdcb55883b6fb`
- 作者日期: 2025-03-26T12:01:15+08:00
- 原始标题: feat: handle error for async effects

### C-78c7ca4

- Commit: [`78c7ca4bf11a64cf5589aee3cb6bb1a5e8988db3`](https://github.com/cordiverse/cordis/commit/78c7ca4bf11a64cf5589aee3cb6bb1a5e8988db3)
- 第一父: `d7fc02d072e09bdd5f100c1874ffe77bd40afea9`
- 作者日期: 2025-03-26T12:14:47+08:00
- 原始标题: fix: handle async effect rejections

### C-938513b

- Commit: [`938513ba6188fbfc414d3cc8f5e283105d0e46fd`](https://github.com/cordiverse/cordis/commit/938513ba6188fbfc414d3cc8f5e283105d0e46fd)
- 第一父: `44a38e1db71ef054a871754467c03bd883afbc08`
- 作者日期: 2026-05-12T15:14:11+08:00
- 原始标题: fix(core): do not emit unhandleRejections

### C-4a526ea

- Commit: [`4a526ea5992a243076166071ffecad46e597b704`](https://github.com/cordiverse/cordis/commit/4a526ea5992a243076166071ffecad46e597b704)
- 第一父: `95da4e0079e95387401ea17aac1591be480d0790`
- 作者日期: 2025-04-01T22:00:24+08:00
- 原始标题: feat: add UNLOADING state

### C-e3545f7

- Commit: [`e3545f75a735d7fa574c748e8154fc4445196dd6`](https://github.com/cordiverse/cordis/commit/e3545f75a735d7fa574c748e8154fc4445196dd6)
- 第一父: `1c4db194e2479cc66ed378f4873bbe627a24ea14`
- 作者日期: 2025-04-03T22:40:27+08:00
- 原始标题: feat: fiber version lock

### C-c261dd2

- Commit: [`c261dd2c13d65b1994adb1cdc10d7dba61542523`](https://github.com/cordiverse/cordis/commit/c261dd2c13d65b1994adb1cdc10d7dba61542523)
- 第一父: `10e1b1fd48d460dd1c203ce3e57b81daff09d3cb`
- 作者日期: 2026-10-10T15:43:31+08:00
- 原始标题: fix(core): track reload revisions in fiber epochs (#189)

### C-c21bb22

- Commit: [`c21bb22737eaad1185b72ac60b9619fa8971c806`](https://github.com/cordiverse/cordis/commit/c21bb22737eaad1185b72ac60b9619fa8971c806)
- 第一父: `70301750e347a5620bbad6710469b0607c19d2d3`
- 作者日期: 2025-04-02T20:23:08+08:00
- 原始标题: feat: support fiber = await ctx.plugin()

### C-9d39628

- Commit: [`9d3962832000d7311968a4f06e66f1c9053b7b05`](https://github.com/cordiverse/cordis/commit/9d3962832000d7311968a4f06e66f1c9053b7b05)
- 第一父: `c21bb22737eaad1185b72ac60b9619fa8971c806`
- 作者日期: 2025-04-02T20:45:55+08:00
- 原始标题: refa: adjust exports

### C-8618a49

- Commit: [`8618a49c170948564e9f94a2b8e7bf7aa8e36cbf`](https://github.com/cordiverse/cordis/commit/8618a49c170948564e9f94a2b8e7bf7aa8e36cbf)
- 第一父: `dd8bf6e838c8fc8fd661c09a6507d54e9fc46161`
- 作者日期: 2026-07-13T16:49:45+08:00
- 原始标题: fix(core): fiber.update() on wrapped fiber (#29)

### C-752dbee

- Commit: [`752dbee9515f43f6c84c7adbb1caeaa6ecab4c0a`](https://github.com/cordiverse/cordis/commit/752dbee9515f43f6c84c7adbb1caeaa6ecab4c0a)
- 第一父: `be7d36ea758e83563e9bf3d3e7afe30a626853f2`
- 作者日期: 2026-08-07T16:36:30+08:00
- 原始标题: fix(core): keep wrapped fiber state canonical (#40)

### C-10194de

- Commit: [`10194debe2ed403487a11452a20296b9004a6de2`](https://github.com/cordiverse/cordis/commit/10194debe2ed403487a11452a20296b9004a6de2)
- 第一父: `8cc9e33fab69e2d0476d126baaf2acb24e6a6ab4`
- 作者日期: 2026-08-29T02:51:46+08:00
- 原始标题: fix(core): do not re-enter lifecycle from a failed outcome (#98)

### C-2ceea23

- Commit: [`2ceea231802cc23892b4ad10012c55c7dd4982d4`](https://github.com/cordiverse/cordis/commit/2ceea231802cc23892b4ad10012c55c7dd4982d4)
- 第一父: `2df12b5fa2d2dba34df1cdb1713c539c17f092af`
- 作者日期: 2026-09-03T18:43:16+08:00
- 原始标题: fix(core): do not leave fiber failures unhandled (#109)

### C-be7d36e

- Commit: [`be7d36ea758e83563e9bf3d3e7afe30a626853f2`](https://github.com/cordiverse/cordis/commit/be7d36ea758e83563e9bf3d3e7afe30a626853f2)
- 第一父: `29581f6d0120a41d00a28610ff8b0187274e85b2`
- 作者日期: 2026-08-06T18:48:10+08:00
- 原始标题: fix(core): apply shadows to callable services (#37)

### C-8abd903

- Commit: [`8abd90346c539d52a5a30247de2906cc6a3d5558`](https://github.com/cordiverse/cordis/commit/8abd90346c539d52a5a30247de2906cc6a3d5558)
- 第一父: `752dbee9515f43f6c84c7adbb1caeaa6ecab4c0a`
- 作者日期: 2026-08-07T16:39:29+08:00
- 原始标题: fix(core): track direct service callers (#35)

### C-4cfd19a

- Commit: [`4cfd19aa58c671c6414a4d2e235593629d5b9e82`](https://github.com/cordiverse/cordis/commit/4cfd19aa58c671c6414a4d2e235593629d5b9e82)
- 第一父: `b912d3997ab8e819f8b112edc0b8ee0dfd77132d`
- 作者日期: 2026-08-31T22:49:33+08:00
- 原始标题: fix: resolve def-site service injection

### C-7e9eb09

- Commit: [`7e9eb09bdcd7fd676afb14fdfa2df55e4ba5e258`](https://github.com/cordiverse/cordis/commit/7e9eb09bdcd7fd676afb14fdfa2df55e4ba5e258)
- 第一父: `db20555225887a3e8a752530cf1e7e8701bd21f7`
- 作者日期: 2026-10-14T21:12:05+08:00
- 原始标题: feat(core): merge injected metadata before context intercepts (#206)

### C-8487fc5

- Commit: [`8487fc5514a085a7a3f26bc60da5cf633765d246`](https://github.com/cordiverse/cordis/commit/8487fc5514a085a7a3f26bc60da5cf633765d246)
- 第一父: `2c633c63bddbc8d157af0d6e98c05583d32d2269`
- 作者日期: 2026-07-15T00:20:43+08:00
- 原始标题: fix(core): make ctx.parallel await all listeners and aggregate errors

### C-29581f6

- Commit: [`29581f6d0120a41d00a28610ff8b0187274e85b2`](https://github.com/cordiverse/cordis/commit/29581f6d0120a41d00a28610ff8b0187274e85b2)
- 第一父: `fd96b0a14559473cebce2a563e5b00b3ee0a5a90`
- 作者日期: 2026-08-06T18:39:51+08:00
- 原始标题: perf(core): avoid binding callbacks in event dispatch (#38)

### C-1c1a10e

- Commit: [`1c1a10e37e6e08abb280f267f50917e605a5e87c`](https://github.com/cordiverse/cordis/commit/1c1a10e37e6e08abb280f267f50917e605a5e87c)
- 第一父: `cb770296ad305e15d8b446819ef7efafdb8148af`
- 作者日期: 2026-08-29T23:43:20+08:00
- 原始标题: fix(core): dispatch symbol and prototype-named events (#51)

### C-9f5e690

- Commit: [`9f5e69062995a939f5c76b8d503a4421b80a0bf3`](https://github.com/cordiverse/cordis/commit/9f5e69062995a939f5c76b8d503a4421b80a0bf3)
- 第一父: `518b8bc8a390c212c6b0e0db5bc5e2e36b5ab58e`
- 作者日期: 2026-10-10T01:48:43+08:00
- 原始标题: fix(core): report parallel dispatch mode (#136)

### C-1a87f46

- Commit: [`1a87f460c997f371f4b11a6c3e015181316ccfe9`](https://github.com/cordiverse/cordis/commit/1a87f460c997f371f4b11a6c3e015181316ccfe9)
- 第一父: `179658bac3234dce54967fdfdd89181a181822aa`
- 作者日期: 2026-10-14T17:32:02+08:00
- 原始标题: feat(core): describe the failing event in parallel AggregateError (#205)

### C-5b195b3

- Commit: [`5b195b3b90a1fffa7b59c7986a627576f542fcf8`](https://github.com/cordiverse/cordis/commit/5b195b3b90a1fffa7b59c7986a627576f542fcf8)
- 第一父: `4cfd19aa58c671c6414a4d2e235593629d5b9e82`
- 作者日期: 2026-08-31T23:43:30+08:00
- 原始标题: fix(core): guard waterfall continuations (#44)

### C-1431598

- Commit: [`143159831b23ee614523eabc007237829d9223c5`](https://github.com/cordiverse/cordis/commit/143159831b23ee614523eabc007237829d9223c5)
- 第一父: `f8ea3cd50f1a5724e8e715995bcde131c9c12b2c`
- 作者日期: 2026-10-09T22:55:41+08:00
- 原始标题: feat(core): resolve plugin config on every reload (#134)

### C-7d0a90d

- Commit: [`7d0a90dde2cc4ed6d3c1c6294e8f4fd758eb02c4`](https://github.com/cordiverse/cordis/commit/7d0a90dde2cc4ed6d3c1c6294e8f4fd758eb02c4)
- 第一父: `c3cc637dfbdc5a088b3bc33342665210b60e9fdb`
- 作者日期: 2026-10-10T14:20:11+08:00
- 原始标题: fix(core): dispose internal/update hooks with the fiber (#56)


### C-1c4db19

- Commit: [`1c4db194e2479cc66ed378f4873bbe627a24ea14`](https://github.com/cordiverse/cordis/commit/1c4db194e2479cc66ed378f4873bbe627a24ea14)
- 第一父: `5b922feb256af596cc4c91a5656cbbc576bff6d5`
- 作者日期: 2025-04-03T17:06:04+08:00
- 原始标题: feat: reflect.notify

### C-542728e

- Commit: [`542728e5a30d249508911341a0c21a9e6a49f06e`](https://github.com/cordiverse/cordis/commit/542728e5a30d249508911341a0c21a9e6a49f06e)
- 第一父: `8618a49c170948564e9f94a2b8e7bf7aa8e36cbf`
- 作者日期: 2026-07-15T00:15:30+08:00
- 原始标题: fix(core): emit internal/service event on service availability change
