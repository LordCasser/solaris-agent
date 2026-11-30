# Python 实现规格（`python/openspec/`）

本目录维护 Solaris Agent 在 Python / `asyncio` 运行时下的实现约束规格与语言内部变更提案。

## 分层职责

| 层级 | 目录位置 | 职责范围 |
|---|---|---|
| 根规格层 | [`openspec/`](../../openspec/README.md) | 定义三语言共同的功能范围、公开 API 语义、数据 Schema 与可观察执行边界 |
| 语言实现层 | `python/openspec/`（本目录） | 定义 Python 特有的协程与同步提交边界、存储编码、可选依赖（`aiohttp`、`mcp`）及模块落点，通过链接引用根规格而不复制共同行为条款 |

当语言层描述与根规格发生冲突时，始终以根规格为准并修正本层文档。凡涉及公开接口、共同 Schema、授权、停止或恢复语义的变更，必须先在根 `openspec/changes/` 立项并安排三语言同步验收；本目录的 `changes/` 仅记录只改变 Python 内部结构或性能、不改变外部可观察语义的变更。

## 目录内容

- [specs/native-runtime/spec.md](specs/native-runtime/spec.md)：Python 原生运行时规格，涵盖：
  - 包根导出面（`solaris_agent.__all__`）与私有单下划线内部方法隔离；
  - 声明深拷贝冻结与同步/协程宿主回调兼容边界；
  - 单 `asyncio` 事件循环下的同步 Journal 提交、`os.fsync` 落盘确认、响应正文去重、显式 `sessionId` 绑定的派生发布索引（默认 `<sid>/index/`，`'flat'` 为 `<sid>.index/`）及严格零副作用 `read_only` 只读快照加载；
  - 基于 POSIX `fcntl.flock` 或 Windows `msvcrt.locking`（含 `CLOEXEC` 与进程内 canonical owners 防重入集合）的独占锁，默认中性锁文件名 `.lock`，支持 `lock_scope="volume" | "session"` 与声明式 `StorageOptions` 布局（默认 `'per-session-dir'`，兼容 `'flat'`）；
  - 每通道 `implementationHash` 计算、会话绑定与显式 `rebind` / `recover`；
  - 受监督父子对话委派、调用期资格守卫（`Qualification`）、同树 `observe(wait=true)` 有向图防环与 `ask`/`send` 来源闭包；
  - Chat Completions 流式解码、语义与传输字节双上限、五项 Token 用量确认与表面纯函数投影；
  - 零默认核心依赖与可选 extra（`aiohttp`、`mcp`）的函数内按需导入及 wheel 打包边界。
- `changes/`：Python 内部存储与诊断变更记录，包括 [Windows 卷锁与派生索引](changes/windows-volume-storage/proposal.md)、`journal-read-index`、`journal-publication`、`transport-attribution-diagnostics`。

## 规格结构校验

在 `python/` 目录下可执行语言层 OpenSpec 结构校验：

```sh
cd python
openspec validate --all --strict --no-interactive
```

运行时测试与 wheel 打包验证命令见 [Python 包 README](../README.md)。
