# Cordis 的插件接口与生命周期

固定版本：独立 `cordiverse/cordis@9aa1415af032f9a8f48253e7138a518da0dc7ed0`。Cordis 是通用插件运行时，本身没有 LLM、prompt、Agent task、subagent 或对话存储。它提供这些能力的装配机制，而不是这些业务能力本身。DSH 使用的是另一个仓库中的 vendored 分支，不能合并叙述其行为。

## 1 模块树与导入边界

```text
packages/
  core/
    package.json                 # 发布包名 cordis
    src/
      index.ts                   # public re-exports
      context.ts                 # Context 与内建服务
      registry.ts                # Plugin 形状与安装
      service.ts                 # Service 提供与调用追踪
      reflect.ts                 # 服务绑定/反射机制
      fiber.ts                   # 激活、effect、更新、释放
      events.ts
      logger.ts
      utils.ts
    tests/{plugin,dispose,isolate,service-dispose,update}.spec.ts
  loader/src/{index,internal,resolve}.ts
  include/src/
  group/src/
  hmr/src/
  timer/src/index.ts
  logger-console/src/
```

根 facade 的真实代码只有这些 re-exports：

```typescript
export * from './context.ts'
export * from './events.ts'
export * from './fiber.ts'
export * from './logger.ts'
export * from './registry.ts'
export * from './service.ts'
export * from './utils.ts'
```

源码：[packages/core/src/index.ts:1–7](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/index.ts#L1-L7)。

`reflect.ts` 没有在该 facade 逐项 `export *`；Context 仍持有 ReflectService。应区分可通过 Context 用的能力与根模块直接导出的类。`package.json` 声明 `./src/*`，但 `files` 只列 `lib` 与 `bin.js`，所以“允许这个导入路径”与“发布产物包含目标文件”还需分开核对；本轮未执行 pack 或下载 tarball 验证分发产物。core 普通 dependencies 是 `cosmokit` 和 `@standard-schema/spec`；loader/include 是 optional peers。[packages/core/package.json:1–49](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/package.json#L1-L49)

这表示 core 不负责把磁盘配置树、HMR watcher、timer 实现全部绑入一个类。是否加载这些插件由宿主决定。loader 是另一个发布包，依赖 core 的 peer contract。[packages/loader/package.json:1–16](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/package.json#L1-L16)、[packages/loader/package.json:37–54](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/package.json#L37-L54)

DSH vendored 版本则为源码分发补入 `src`，其说明记录了 export map 指向缺失文件的发布风险。这是包接口与发布 payload 需要一起审查的具体例子；仍不代表本轮验证了 npm tarball。[vendor/README.md:48–49](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/README.md#L48-L49)

## 2 Plugin 是三种可执行形状

真实接口摘录：

```typescript
export type Plugin<T = any> =
  | Plugin.Function<T>
  | Plugin.Constructor<T>
  | Plugin.Object<T>

export namespace Plugin {
  export interface Base<T = any> {
    name?: string
    Config?: StandardSchemaV1<any, T>
    inject?: Inject
    provide?: string | string[]
    intercept?: Dict<boolean>
  }
```

源码：[packages/core/src/registry.ts:63–75](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L63-L75)。

```typescript
  export interface Function<T = any> extends Base<T> {
    (ctx: Context, config: T): any
  }

  export interface Constructor<T = any> extends Base<T> {
    new (ctx: Context, config: T): any
  }

  export interface Object<T = any> extends Base<T> {
    apply(ctx: Context, config: T): any
  }
```

源码：[packages/core/src/registry.ts:82–92](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L82-L92)。

`Config` 在这里是 Standard Schema，而非 DSH 使用方式的自动同义词。当前 `resolveConfig` 调用 `~standard.validate`，明确拒绝 async validation。`inject` 表示依赖；`provide` 等是元数据。类型存在不代表对应服务已安装。[packages/core/src/fiber.ts:34–45](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L34-L45)

安装路径是 `ctx.plugin(...)` → Registry 解析 function 或 object.apply → 以 callback 建 runtime registry 项 → 创建 Fiber。返回值是 `Object.create(fiber)` 加 `.then` 的 PromiseLike wrapper，`await ctx.plugin(...)` 才走 fiber.await。因此 wrapper、真实 fiber、plugin 定义对象不是同一对象身份。[packages/core/src/registry.ts:144–155](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L144-L155)、[packages/core/src/registry.ts:193–212](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L193-L212)

**优点**：函数、小对象、service class 可用同一安装入口，配置类型可从 plugin 推导。**代价**：function 本身、模块 namespace、default export、class instance 与安装 handle 各有不同作用；读 API 时必须辨清，不能用名字都叫 plugin 就混为一体。

## 3 Service 如何暴露给 consumer

`Service` 构造时调用 `ctx.reflect.provide(name, self, check)`。同时设置 tracker，记录服务 `ctx` 字段及关联名称，以便通过 context 访问时保留调用方信息。[packages/core/src/service.ts:18–36](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/service.ts#L18-L36)

timer 插件给出了完整例子：

```typescript
import { Context, Service } from 'cordis'

declare module 'cordis' {
  interface Context extends Pick<TimerService, 'interval' | 'timeout' | 'throttle' | 'debounce' | 'setTimeout' | 'setInterval'> {
    timer: TimerService
  }
}

type Scheduled<F extends (...args: any[]) => any> = ((...args: Parameters<F>) => void) & { dispose: () => void }

export class TimerService extends Service {
  constructor(ctx: Context) {
    super(ctx, 'timer')
    ctx.mixin('timer', ['timeout', 'interval', 'throttle', 'debounce', 'setTimeout', 'setInterval'])
```

源码：[packages/timer/src/index.ts:1–14](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/timer/src/index.ts#L1-L14)。

这里的三个动作不同：

1. `declare module 'cordis'` 为 TypeScript Context 补类型。
2. `super(ctx, 'timer')` 实际提供服务。
3. `ctx.mixin(...)` 让特定方法可以从 Context 直接调用。

只复制 declaration 不会安装 timer；只在配置里写 `inject=['timer']` 也不会自动下载和选择 timer provider。消费需要运行时存在匹配的 service binding。

## 4 Scope 与 effect 的真正用途

Context 构造四个核心服务 reflect/registry/events/logger，并建立 root Fiber。`extend()` 基于原型创建派生 context；`isolate(name, label)` 给某服务名设隔离 symbol；`intercept` 在派生链携带配置。它们在同一个 JavaScript 进程中工作，不能阻止恶意插件访问 Node、文件或网络。[packages/core/src/context.ts:36–77](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/context.ts#L36-L77)

timer 的 effect 展示了资源为何需要挂到安装 scope：

```typescript
    if (callback) {
      const dispose = this.ctx.effect(() => {
        const timer = setTimeout(() => {
          dispose()
          callback()
        }, delay)
        return () => clearTimeout(timer)
      }, 'ctx.timeout()')
      return dispose
```

源码：[packages/timer/src/index.ts:32–40](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/timer/src/index.ts#L32-L40)。

effect 的 acquire 部分启动 timer，返回的 disposer 清 timer；调用方 context 释放时可找到这份资源。Fiber 支持函数 disposer、同步/异步 iterable 及 Promise 等 effect 形式。[packages/core/src/fiber.ts:48–65](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L48-L65)、[packages/core/src/fiber.ts:226–268](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L226-L268)

这是“插件资源所有权”的机制；Detached Promise、没有登记的 OS 资源或不遵守取消协议的代码不会仅因有 Fiber 就自动停下。

## 5 当前 teardown 顺序的版本边界

这个独立 upstream 快照在 `_unload()` 中先等待自身 provisions 的 dependents 清空，再并发释放自身 effects，最后解除自己对 provider 的引用。真实关键片段：

```typescript
  private async _unload() {
    // Dependents are notified when this fiber leaves ACTIVE, but may still
    // access its services during their own teardown, so the effects of this
    // fiber are only disposed after every dependent has unloaded.
    while ([...this.provisions].some(impl => impl.dependents.size)) {
      await new Promise<void>((resolve) => this._release = resolve)
    }
    this._release = undefined
    await Promise.all(this._disposables.clear().map(async (dispose) => {
```

源码：[packages/core/src/fiber.ts:444–452](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L444-L452)。

它保护 consumer 清理时仍需读取 provider 的场景，但并不承诺同一 fiber 的所有 sibling effects 按书写顺序串行清理。`service-dispose.spec.ts` 通过 gate 暂停 consumer cleanup，检查 provider 仍 open，最后 timeline 为 consumer read → provider closed。[packages/core/tests/service-dispose.spec.ts:95–128](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L95-L128)

**不要外推到 DSH**：DSH 固定快照的 vendored Fiber 没有同样的全 provider dependent barrier；详见 [DSH 生命周期版本差异](../../research/deepseek-harness/cordis-lifecycle-and-reload.md)。loader 更新是否事务性回退、失败时资源是否保留，也须分别查各分支，不从此处的接口形状推出。

## 6 Loader 与宿主装配

Loader 在单独包中扩展 EntryTree，提供 loader 服务，跟踪模块解析，并在 internal/config 路径做 interpolation。仅 entry 自己的 fiber 处理对应 config，避免继承来的 entry 被误认。internal/commit 将候选 config 写回 entry/tree；这个事件不表示更新后的 runtime 已成功，因为 Fiber 在赋值和实际 restart 之前发出它。[packages/loader/src/index.ts:49–96](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/loader/src/index.ts#L49-L96)

事件顺序证据：[packages/core/src/fiber.ts:490–514](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/fiber.ts#L490-L514)。

这是一种配置驱动的 composition root：配置树描述 plugin 及参数，runtime 处理依赖可用性与生命周期。它不是 Agent 数据库；序列化配置不会序列化 function closure、Service instance 或正在跑的任务。

## 7 测试与借鉴条件

- core 的测试分别覆盖 plugin、service、isolate、shadow、dispose、update；service-dispose 专门用可控 gate 测依赖保活顺序。[packages/core/tests/service-dispose.spec.ts:5–27](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L5-L27)、[packages/core/tests/service-dispose.spec.ts:48–70](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/tests/service-dispose.spec.ts#L48-L70)
- `plugin` 的多形状与 `ctx.inject` 属于运行时 contract，不能只靠 TypeScript 编译测试代替。
- loader/include/HMR 的集成行为在各包测试中，core 释放测试不等价于配置修改全部安全。

**可借鉴**：让服务注册、事件监听和 timers 都归属明确的安装 scope；让 typed declaration 与运行时安装各司其职；用 teardown 顺序断言验证真实生命周期。**适用条件**：确实有动态插件、可替换服务或多个隔离服务图。**成本**：依赖图、proxy context、异步 effect、reload 与错误处理引入额外状态，开发者需要遵守其所有权协议；它不会替应用解决 durable execution 或插件信任问题。
