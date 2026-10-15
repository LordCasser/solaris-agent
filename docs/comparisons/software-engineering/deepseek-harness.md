# DeepSeek Harness 的能力分包与装配

固定版本：`571902028a75c64c1d767f4ae5fd099485f0ddf0`。核心特点是把 capability contract、具体 backend、模型可调用 consumer 分开，并通过 vendored Cordis 装配。这里讨论结构和接口；生命周期与恢复强度需结合 [历史审计](../../research/deepseek-harness/README.md) 阅读。

## 1 真实模块树

以下为实际目录的相关子集，注释是本专题说明。

```text
packages/
  core/
    agent/src/{index,types,runtime-types}.ts
    agent-loop/src/{index,agent}.ts
    session/src/
    scope/src/{index,store}.ts
    system-prompt/src/index.ts
    tools/src/{index,types,schema,presentation}.ts
  llm/
    llm/src/{index,types,message,call-config}.ts
    llm-deepseek/src/
    llm-pi-ai/src/{index,adapter,config,stream,replay}.ts
  fs/
    fs/src/{index,types}.ts
    fs-local/src/{index,fsio}.ts
    fs-sandbox/src/
    fs-observation-policy/src/
    tool-fs/src/{index,read,write,edit,sandbox}.ts
  subagent/
    subagent/src/
    subagent-spawn-in-process/src/
    subagent-fork-in-process/src/
    subagent-acp/src/
    tool-subagent/src/
  session/
    session-persistence/src/
    session-persistence-jsonl/src/
    session-format/src/
    session-projection/src/
  bundle/base/cordis.patch.yml
  test-support/{agent-loop-testkit,loader-smoke,llm-replay,session-snapshot}/
apps/cli/src/profile-boot.ts
vendor/cordis/src/
```

这不是单纯按技术类型分 `services/`、`utils/`：`fs`、`llm`、`subagent` 各自有契约与实现；`core/tools` 负责跨工具执行协议；profile 决定部署采用哪一种实现。源码入口：[packages/fs/fs/src/index.ts:1–89](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs/src/index.ts#L1-L89)、[packages/subagent/subagent/src/index.ts:1–26](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/index.ts#L1-L26)、[apps/cli/src/profile-boot.ts:1–39](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/apps/cli/src/profile-boot.ts#L1-L39)。

## 2 公开入口与实际依赖

`dsh-llm/package.json` 的根入口提供 LlmRuntime、LlmAdapter 等；另公开 `./types`、`./brand`、`./message`、`./assistant-stream`、`./typert`、`./remote`，还有源码子路径。前四类便于低层/类型消费，后两类是 host 与 remote client 的不同生成入口，不能把它们合并成“一份任意地方都能导入的服务对象”。[packages/llm/llm/package.json:13–57](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/package.json#L13-L57)

真实 export map 摘录：

```json
  "exports": {
    ".": {
      "types": "./lib/types/index.d.ts",
      "default": "./lib/index.js"
    },
    "./types": {
      "types": "./lib/types/types.d.ts",
      "default": "./lib/types/types.js"
    },
    "./brand": {
      "types": "./lib/types/brand.d.ts",
      "default": "./lib/types/brand.js"
    },
```

源码：[packages/llm/llm/package.json:16–28](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/package.json#L16-L28)。

`dsh-tools` 的 `peerDependencies` 列出 agent、LLM、scope、session、system-prompt、approval、sandbox 等协作包；普通 dependencies 包括 brand、util-values、schemastery。它表达安装与类型依赖，并不能替代插件 `inject` 或 profile 装配。源码暴露 `./src/*` 也意味着不能把导出表夸大为严格封闭边界。[packages/core/tools/package.json:16–71](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/package.json#L16-L71)

`dsh-llm` 是 provider-neutral 服务，但其根模块仍含 adapter registry、错误与 streaming orchestration，并非“契约包只能放 interface”。[packages/llm/llm/src/index.ts:1–78](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/src/index.ts#L1-L78)

## 3 一个完整的 contract provider consumer 实例

### Contract 由 fs 定义

`FileSystem extends Service` 注册为 `ctx.fs`；Context module augmentation 声明可见类型。它规定 target identity、processPath、URI、读写与原子 mutation 的语义。`cwd` 是路径解析条件，不天然是访问限制。[packages/fs/fs/src/index.ts:45–89](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs/src/index.ts#L45-L89)、[packages/fs/fs/src/index.ts:123–170](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs/src/index.ts#L123-L170)

```typescript
/**
 * Abstract filesystem provider. Targets must preserve identity across aliases;
 * reads expose regular UTF-8 text or typed errors, listings are stable and
 * content-free, and mutations are atomic. Optional guards add stale protection
 * without changing the unguarded provider contract.
 */
export abstract class FileSystem extends Service {
  constructor(ctx: Context) {
    super(ctx, 'fs')
  }
```

源码：[packages/fs/fs/src/index.ts:81–90](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs/src/index.ts#L81-L90)。

### Provider 由 fs-local 或 fs-sandbox 实现

`LocalFileSystem extends FileSystem` 处理 host 文件系统、realpath、watch 与 per-target mutation locks。其说明明确写出本地 `cwd` 不是 containment boundary；隔离需要更严格 backend 或执行权限机制。这种分离允许 consumer 不知道本地或远端 OS，但也要求部署正确装上安全实现，不能把 interface 存在当安全保证。[packages/fs/fs-local/src/index.ts:62–115](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs-local/src/index.ts#L62-L115)

### Consumer 由 tool-fs 提供

`tool-fs` 拥有模型 schema、read window、格式化与 observation，依赖 `tools`、`fs`、`systemPrompt`、`workingDirectory`，没有选择 `LocalFileSystem`。`read_image` 通过嵌套 `ctx.inject(['attachments'], ...)` 按能力存在与否安装。[packages/fs/tool-fs/src/index.ts:1–23](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/index.ts#L1-L23)、[packages/fs/tool-fs/src/index.ts:66–98](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/index.ts#L66-L98)

```typescript
/** Cordis plugin name used by loader diagnostics. */
export const name = 'tool-fs'

/** Services required by the filesystem tool suite. */
export const inject = ['tools', 'fs', 'systemPrompt', 'workingDirectory']
```

源码：[packages/fs/tool-fs/src/index.ts:19–23](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/index.ts#L19-L23)。

函数插件导出 `name` / `inject` / `Config` / `apply`；service provider 采用 service class。这种 export 形状是 loader 约定，不能随意加 default export。实际默认导出丢 namespace 元数据的事故与修复见 [Cordis 历史专题](../../research/deepseek-harness/cordis-lifecycle-and-reload.md)。

**逻辑与代价**：多个 consumer 可复用同一 provider，替换文件系统不必复制模型工具；代价是能力契约需要覆盖当前消费者、注册/配置分散到多个包，review 必须沿调用链跨包阅读。

## 4 Tool schema 与运行时状态不是一回事

`ToolDefinition extends ToolSchema` 增加 canonical output schema、render、execute、并发判定和 timeout 等。执行返回 lossless JSON canonical value，再由纯 render 投影为模型 content，由 presentationMeta 生成可重放 UI metadata。这样工具的实际数据、模型文字和展示不会被一个字符串字段绑死。[packages/core/tools/src/index.ts:214–281](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L214-L281)

```typescript
export interface ToolOutputDefinition {
  /** Raw supported JSON Schema enforced against every successful canonical value. */
  readonly schema: JsonSchemaNode
  /** Pure projection from validated arguments and value to Native/model content. */
  render(args: unknown, value: JsonValue): ContentBlock[]
  /** Pure replayable presentation projection for native and nested calls. */
  presentationMeta?(args: unknown, value: JsonValue): JsonValue
}

/** A registered tool: its schema plus the execution function. */
export interface ToolDefinition extends ToolSchema {
  /** Mandatory canonical output declaration. */
  readonly output: ToolOutputDefinition
  /**
   * Run one accepted call and return only its canonical lossless-JSON value.
   * Async work must observe or forward `exec.signal` and settle only after its
   * owned work reaches quiescence. The registry preserves caller cancellation
   * through around-dispatch signal replacement and does not abandon this
   * promise, but it cannot hard-kill same-process code.
   * @param args - losslessly snapshotted, frozen model arguments.
   * @param exec - execution identity, cancellation signal, and context deferral.
   * @returns the canonical value declared by `output.schema`.
   */
  execute(args: unknown, exec: ToolRunContext): Promise<unknown>
```

源码：[packages/core/tools/src/index.ts:214–237](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L214-L237)。

限制也写在契约中：`execute` 必须遵守/转发 signal 并等自己的工作停止；registry 不会因为 signal 触发就能强杀同进程代码。timeout metadata 不进入模型 schema，依赖相应 wrapper 执行。这是 cooperative cancellation，不是 OS 隔离。[packages/core/tools/src/index.ts:228–265](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L228-L265)

`register()` 不只是 Map.set：检查 output/schema/timeout/reserved name 后，通过 `layers.effect(this.ctx, ...)` 建 scope-owned registration 并返回 disposer。scope-local tools 可 shadow global tools；同一 layer 重名拒绝。[packages/core/tools/src/index.ts:1065–1095](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1065-L1095)

## 5 Scope 生命周期与状态拆分

`ScopeKey = object` 是运行时不透明身份；`createScope` 建背后的 Cordis plugin fiber，标记 context，返回 raw disposer 与共享 Promise disposer。scope chain 用于 registration 向下继承、event 向祖先 admission；它不是持久 ID，也不是安全主体。[packages/core/scope/src/index.ts:14–39](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/src/index.ts#L14-L39)、[packages/core/scope/src/index.ts:104–146](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/src/index.ts#L104-L146)

```typescript
export function createScope(ctx: Context, key: ScopeKey, options?: CreateScopeOptions): Scope {
  if (options?.parent !== undefined) bindScopeParent(key, options.parent)
  const fiber = ctx.plugin(scope)
  const scoped: Context = fiber.ctx.extend({ [kScope]: key })
  let disposing: Promise<void> | undefined
  return {
    ctx: scoped,
    rawDispose: fiber.dispose,
    dispose: () => (disposing ??= quiesceFiber(fiber)),
  }
```

源码：[packages/core/scope/src/index.ts:137–146](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/src/index.ts#L137-L146)。

三个不同状态面：

- `agent/runtime-types.ts` 放 live runtime vocabulary、Inbox 与 streaming frames；文件明确将 durable turn/step facts 留给 session events。[packages/core/agent/src/runtime-types.ts:1–23](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent/src/runtime-types.ts#L1-L23)
- `core/tools/types.ts` 扩充 `SessionEventMap`，用可重放 event payload 记录 PTC dispatch；不是把 execute callback 序列化。[packages/core/tools/src/types.ts:11–61](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/types.ts#L11-L61)
- `session-persistence` 定义 handle-based append/flush/read/write ownership。`append` 是 best-effort，`flush` 才是 durability barrier，不能把“append-only”直接解释为每次 append 都已耐久落盘。[packages/session/session-persistence/src/index.ts:117–167](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-persistence/src/index.ts#L117-L167)

`agent-loop` 另有 FactoryOwnership，跟踪 live agents/startup work，停止 admission、abort 并等待 settlement。这是 harness 自己的业务所有权，不应直接由 Cordis fiber 生命周期替代。[packages/core/agent-loop/src/index.ts:103–157](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/index.ts#L103-L157)

特别注意：DSH vendored Cordis 与独立 upstream 固定 commit 的 provider teardown 顺序不同；本专题不把 upstream 的 dependent barrier 外推到 DSH。见 [逐行历史对照](../../research/deepseek-harness/cordis-lifecycle-and-reload.md)。

## 6 其余必备环节如何连接

| 环节 | 所有者与接口 | 工程含义 |
|---|---|---|
| Model | `LlmRuntime` / `LlmAdapter`；`llm-pi-ai` 导出 `inject=['llm']` 并注册路由 | provider wire 适配不进入 agent-loop；retry/default/discovery 仍有 registry 合同 |
| Prompt/context | `systemPrompt` registry；section/context 各自 `name/order/text` | prompt 贡献有明确排序与 scope；动态函数先物化，不能只保存 closure |
| Agent/task | `agent` API 和 `agent-loop` driver 分开 | API 消费者不必绑定唯一 loop 实现；实际 teardown 由 loop owner 管 |
| Subagent | named-provider registry；spawn/fork/ACP provider；tool consumer 独立 | 用户可调用表面与 child runtime 分离；publication/ownership-transfer 有明确边界 |
| Policy | executor、sandbox、approval 与工具 pipeline | 工具描述或 schema 隐藏不能代替执行端判定 |
| Persistence | session format、backend、projection 分包 | durable vocabulary 与 query/read model 生命周期可分别演进 |

证据：[packages/llm/llm-pi-ai/src/index.ts:77–95](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm-pi-ai/src/index.ts#L77-L95)、[packages/llm/llm/src/index.ts:168–208](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/src/index.ts#L168-L208)、[packages/core/system-prompt/src/index.ts:41–129](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/src/index.ts#L41-L129)、[packages/subagent/subagent/src/index.ts:1–26](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/index.ts#L1-L26)。审批/隔离边界见 [DSH 深入审计](../../research/deepseek-harness/README.md)，不在本节从包名追加保障。

## 7 Host composition root 是 profile 与 bundle

CLI 的 `profile-boot.ts` 统一解析 profile、bundle patch、用户 patch、CLI overlay、启动与有界 shutdown。`base/cordis.patch.yml` 明确说 row order 不承担 load semantics，activation 由 service availability 驱动；patch 覆盖一个 row 的整个 config，不是任意深合并。[apps/cli/src/profile-boot.ts:1–39](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/apps/cli/src/profile-boot.ts#L1-L39)、[packages/bundle/base/cordis.patch.yml:1–13](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/bundle/base/cordis.patch.yml#L1-L13)

真实 composition 摘录：

```yaml
    # The pi-ai multi-provider twin, mounted dormant: zero routes (and no extra
    # models in the picker) until a `llm-pi-ai:` settings section supplies provider
    # profiles — then those routes register live, keys resolving per request
    # through their apiKeyEnv references, and drop again when the section empties.
    # Supplying those profiles is exactly what the web Models page does. Which
    # adapters exist is composition; which providers run is the user's settings
    # document.
    - id: llm-pi-ai
      name: '@deepseek-ai/dsh-llm-pi-ai'

    - id: session-persistence-jsonl
      name: '@deepseek-ai/dsh-session-persistence-jsonl'
      config:
        root: !!js dshHomePath('sessions')
```

源码：[packages/bundle/base/cordis.patch.yml:128–141](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/bundle/base/cordis.patch.yml#L128-L141)。

这段将 adapter 和 persistence provider 交给部署层选择。`llm-pi-ai` 被安装但默认 routes 为空，就是“代码在产品里”与“能力当前启用”不同的具体例子。优点是产品 surface 共享能力图；代价是需要同时调试 package resolution、patch layer 与注入拓扑。

## 8 测试与条件性借鉴

- `core/tools/tests/tools.spec.ts` 直接检查重复注册拒绝，fiber dispose 后工具从 schema 列表消失，以及 tools/change listener 抛错时注册回滚。[packages/core/tools/tests/tools.spec.ts:2088–2129](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/tests/tools.spec.ts#L2088-L2129)
- bundle test 检查 manifest 指向可解析 patch、关键 row 与依赖存在。这只是组合结构检查，不能称为完整 app runtime 验证。[packages/bundle/base/tests/base.spec.ts:1–49](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/bundle/base/tests/base.spec.ts#L1-L49)
- CLI profile test mock boot 并注入 composition/boot/watch/cleanup 等失败，检查清理。它验证 launcher 控制流，也不能替代真实 Loader/app integration。[apps/cli/tests/resolved-profile-boot.spec.ts:16–85](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/apps/cli/tests/resolved-profile-boot.spec.ts#L16-L85)

可借鉴的是把“谁提供能力、谁把能力变成工具、谁选择 provider、谁释放注册”写成独立可检查的界面。适用前提是确有多 backend/多 consumer 或动态装配需求；若只有一条固定执行链，同等拆分可能增加阅读、发布与集成测试成本。没有证据支持把包数或插件化程度当成质量排名。
