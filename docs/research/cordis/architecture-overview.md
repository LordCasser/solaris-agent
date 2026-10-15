# Cordis 插件架构：生命周期、依赖与可撤销扩展

固定来源：Cordis `9aa1415af032f9a8f48253e7138a518da0dc7ed0`；DeepSeek Harness `571902028a75c64c1d767f4ae5fd099485f0ddf0`。本文分别标记上游框架和应用集成，不把两个版本的实现拼成一个版本。

> 提交历史补充：DSH vendored Cordis 与本页对照的上游 Cordis 并非同一清理实现。请同时阅读 [生命周期与热更新历史审计](../deepseek-harness/cordis-lifecycle-and-reload.md)，尤其事务 Loader 的回退及 provider-cleanup 尚未闭合的边界。

> 另见 [Cordis 上游独立历史专题](README.md)：从上游实际 parent diff、现态实现和回归代码追踪核心及 Loader/HMR 的演进。

## 1. 名称与关系

**Cordis** 是此处研究的插件/服务生命周期框架。**Chord** 是 Earendil/Pi 仓库的另一个包；Pi Durable 的依赖声明引用 chord，并没有因此变成 Cordis 应用。见 [packages/durable/package.json](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/package.json)、[packages/chord/README.md](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/chord/README.md)。

DeepSeek Harness 文档明确称它基于 vendored Cordis：[docs/cordis-primer.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/docs/cordis-primer.md#L1-L45)。其 vendor manifest 的 Cordis 上游基线是 56b3d4f...，另列本地修改，不能拿当前 Cordis main 逐行解释该 vendor 版。见 [vendor/README.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/README.md#L1-L28)。

## 2. Context、Plugin、Fiber、Service

- Context 暴露 registry、reflect、events、logger，并通过 Proxy 与可追踪上下文处理服务访问；extend 创建派生上下文视图。
- plugin 可以是函数或带 apply 的对象；Registry 解析实际 callback，以 callback 作为运行时标识，创建相应 Fiber。
- Fiber 持有插件实例的 config、注入依赖、生命周期状态、提供的服务与 disposables。插件定义和一次实例不是同一个对象。
- Service 是可被上下文查找并纳入依赖关系的能力；不是把所有业务对象都强行塞进同一个全局变量。

代码：[packages/core/src/context.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/context.ts#L20-L77)、[packages/core/src/registry.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L125-L210)、[packages/core/src/fiber.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L103-L205)、[packages/core/src/service.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/service.ts)。

## 3. inject 是运行生命周期条件

Fiber._checkImpl 获取当前可用实现；_refresh 用 config revision 和所需 implementation uid 构造 epoch。缺依赖时变成 inactive；依赖实现改变可以触发 unload/reload，而非只在构造器里传一次参数。

源码还明确：已有 error 的失败 Fiber 不因为任意服务变化就自动恢复，要通过 update 清 error。这类细节决定了故障操作面，不能只写“依赖会自动管理”。见 [packages/core/src/fiber.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L368-L441)。

## 4. effect 与卸载语义

注册监听器、服务或其他资源时，需要把 disposer 纳入当前 Fiber 的 effect 范围。_unload 先等待依赖自身服务的 Fiber 卸载，之后清理自己的 disposables，再释放对上游 provider 的依赖。

实现：[packages/core/src/fiber.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L272-L328)、[packages/core/src/fiber.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L444-L478)；事件注册接线：[packages/core/src/events.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/events.ts)。

**具体限定**：源码对 disposables 使用 Promise.all，因此不能凭“可撤销”宣称任意多个独立 effect 都是严格串行逆序释放；若业务要求清理顺序，应放在同一受控清理过程并验证。框架可以卸载登记的 effect，不会自动撤销未登记的文件写入、远端付款或外部系统副作用。

## 5. isolate 与安全

Context.isolate 为某服务名建立新的 symbol 映射，其他服务沿派生上下文继承；它解决服务实例放置与可见性问题。代码：[packages/core/src/context.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/context.ts#L55-L76)；验证材料：[packages/core/tests/isolate.spec.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/isolate.spec.ts)。

这是依赖解析隔离，不是 OS sandbox、网络隔离或不可信 JavaScript 的安全执行边界。对 Solaris 的第三方插件，信任、权限、执行环境和资源限制仍须独立设计。

## 6. 可插拔如何落实到 Agent 提示词：DSH 实例

DSH 的 SystemPrompt service 管理 sections、contexts、tool schemas、variables。Section 具有唯一 name、order、静态文本/动态 provider、interpolate 与 complete 标志；context 是动态模型上下文贡献，和 system section 分开。

定义与 order 常量：[packages/core/system-prompt/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/src/index.ts#L13-L180)。

section/context 注册返回 disposer，并进入作用域层级。assemble 汇总可见 provider、排序、运行 cooperative waterfall；若存在 effective complete section，则最终恢复成唯一 system section，多个 complete section 会失败。也就是说插件的变换能力有具体冲突与覆盖规则，不能笼统称“任何插件随意改系统提示词”。实现：[packages/core/system-prompt/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/src/index.ts#L478-L520)、[packages/core/system-prompt/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/src/index.ts#L606-L688)。

该例展示了“插件生命周期 + prompt contribution registry”的组合方式。它不证明 Cordis 本身内建 Agent 计划、持久 task journal 或模型缓存优化；那些属于应用层。

## 7. 热更新的分层边界

Cordis core 管理依赖与实例；loader/include/hmr 是额外组件，不能把所有热加载能力都归给 Context。DSH vendor 在 loader、include 等处有明确补丁与同步记录，实际采用时必须锁定那个版本。原始清单见 [vendor/README.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/README.md)。

本轮已阅读核心生命周期和 DSH prompt 接线，未执行 HMR 测试，也未全面审计模块缓存、平台差异、配置表达式执行安全。参考测试入口：[packages/core/tests/dispose.spec.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/dispose.spec.ts)、[packages/core/tests/service-dispose.spec.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts)、[packages/core/tests/plugin.spec.ts](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/plugin.spec.ts)。

## 8. 对 Solaris 的待讨论问题

是否需要声明式依赖与资源回收？插件替换对在途调用是 drain、cancel 还是版本共存？服务不可用时工作对象进入什么状态？prompt/工具/权限变化如何原子发布？这些才是可借鉴的合同；尚未决定引入 Cordis 或照搬其 TypeScript 实现。
