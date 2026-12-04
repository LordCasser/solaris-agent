# TypeScript 实现规格（`typescript/openspec/`）

本目录维护 Solaris Agent 在 TypeScript / Node.js 运行时下的实现约束规格与语言内部变更提案。

## 分层职责

| 层级 | 目录位置 | 职责范围 |
|---|---|---|
| 根规格层 | [`openspec/`](../../openspec/README.md) | 定义三语言共同的功能范围、公开 API 语义、数据 Schema 与可观察执行边界 |
| 语言实现层 | `typescript/openspec/`（本目录） | 定义 TypeScript/Node.js 特有的运行时机制、存储编码、事件循环边界、依赖管理与模块落点，通过链接引用根规格而不复制共同行为条款 |

当语言层描述与根规格发生冲突时，始终以根规格为准并修正本层文档。凡涉及公开接口、共同 Schema、授权、停止或恢复语义的变更，必须先在根 `openspec/changes/` 立项并安排三语言同步验收；本目录的 `changes/` 仅记录只改变 TypeScript 内部结构或性能、不改变外部可观察语义的变更。

## 目录内容

- [specs/native-runtime/spec.md](specs/native-runtime/spec.md)：TypeScript 原生运行时规格，涵盖：
  - 包根导出面（`src/index.ts`）与只读句柄接口隔离；
  - 声明深拷贝冻结与宿主回调同步/异步边界；
  - 单事件循环下的同步 Journal 提交、`fsyncSync` 落盘确认、响应正文去重与按需派生发布索引；
  - 基于 Node.js 24+ 内置 `node:sqlite` 的声明式存储布局与跨进程独占锁（默认中性名 `.lock`、默认内聚 `'per-session-dir'` 布局，支持 `lockScope: 'volume' | 'session'`）；
  - 每通道 `implementationHash` 计算、会话绑定与显式 `rebind` / `recover`；
  - 受监督父子对话委派（含隔离 `metadata` 透传）、同树 `observe(wait=true)` 有向图防环、`ask`/`delegate`/`send` 来源闭包与宿主 `postToInbox` 异步事件合并入箱；
  - 内置三线协议（`chat-completions`、无状态 `openai-responses`、四断点缓存 `anthropic-messages`）与来源模型绑定的推理签名隔离、受检多模态图片 `> 8 KiB` 内容寻址原子落盘、语义与传输字节上限、五项总量 Token 用量确认及有界全事件 `watch` 观察流（`503 slow-observer`）；
  - 可选 peer 依赖 `@modelcontextprotocol/sdk` 的惰性动态加载与打包产物边界。
- `changes/`：TypeScript 内部优化与诊断变更记录（如 `journal-read-index`、`journal-publication`、`loop-input-birth-index`、`transport-attribution-diagnostics`）。

## 规格结构校验

在 `typescript/` 目录下可执行语言层 OpenSpec 结构校验：

```sh
cd typescript
openspec validate --specs --strict --no-interactive
```

运行时行为与打包消费验证命令见 [TypeScript 包 README](../README.md)。
