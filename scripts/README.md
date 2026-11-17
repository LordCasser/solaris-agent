# 共同合同检查器

本目录的 `check-*-contract.py` 分两类，**只有第一类当前可运行**。

## 可运行（当前代码）

| 检查 | 驱动对象 |
| --- | --- |
| [check-http-contract.py](check-http-contract.py) | 三语言 `examples/` 里的参考 HTTP 交付层 |

`check-http-contract.py` 是**参考契约夹具，不是 SDK 验收门**。

- SDK 只交付原生函数 API。
- `examples/` 里的服务是把原生 API 包成 HTTP/SSE 的参考实现。
- 这个检查确认「照该参考实现的宿主在三语言上看到相同的可观察交付」。

运行需要 Node.js ≥ 24（TypeScript 侧依赖 `node:sqlite`，在 Node 22 下会以 `ERR_UNKNOWN_BUILTIN_MODULE` 直接退出，看起来像服务启动失败）：

```
cd typescript && npm run build
cd rust && cargo build --example http_server
cd .. && PATH=/opt/homebrew/bin:$PATH python3 scripts/check-http-contract.py python typescript rust
```

最近一次在 `HEAD` 上跑通的结果：`3 implementations: 15 observable results match`。

## 发布前版本核对与包消费

[check-release.py](check-release.py) 核对根 README 的整体版本、三语言包版本、共同 schema 映射，npm/uv/cargo 锁里的包版本，以及根和三个包内的 LICENSE/发布元数据。不驱动会话夹具。可选 `--tag vX.Y.Z`，要求标签与整体版本一致；脚本不创建 tag，也不发布。

包消费检查必须从实际分发产物在源码目录之外安装，再通过公开入口装配：

| 语言 | 入口 | 覆盖 |
| --- | --- | --- |
| TypeScript | `npm --prefix typescript run test:package` | npm tarball、运行时树白名单、严格类型消费、generation 重开 |
| Python | `python/.venv/bin/python python/scripts/check-package.py [--mcp]` | wheel、默认无 MCP、显式 `[mcp]`、generation 重开 |
| Rust | `python/.venv/bin/python rust/scripts/check-package.py` | `.crate` 解包、path 依赖消费、generation 重开 |

这些检查已接入 CI；受控协议和临时数据卷通过不代表真实 provider/MCP 或 registry 发布完成。

## 已退役（重写前实现）

其余 15 个检查驱动的是重写前各语言的夹具服务，那些程序已随 2026-11-10 重写归档到 [`archive/`](../archive/)，当前树里不存在：

| 检查 | 引用的缺失程序 |
| --- | --- |
| `check-timeline-contract.py`（被下面 9 个作为基座） | `python/scripts/timeline-contract-server.py`、`typescript/dist/test/timeline-contract-server.js`、`rust/target/debug/examples/timeline_contract_server` |
| `check-activity-contract.py`、`check-context-contract.py`、`check-conversation-wait-contract.py`、`check-journal-contract.py`、`check-large-response-contract.py`、`check-rebind-contract.py`、`check-session-management-contract.py`、`check-storage-ownership-contract.py`、`check-tool-arguments-contract.py` | 经上面的 `check-timeline-contract.py` 间接引用同一批缺失程序 |
| `check-configuration-contract.py`、`check-delegation-contract.py`、`check-model-usage-contract.py`、`check-workflow-contract.py` | 各自的 `python/scripts/*-runner.py` 与 TS/Rust 对应二进制 |
| `check-reasoning-contract.py` | 同族的夹具程序 |

直接证据：`python3 scripts/check-timeline-contract.py python` 在启动阶段即以 `AssertionError: timeline fixture exited` 失败。

**这些检查当时的结果是真实记录，但当前不可复现。** `docs/implementation-matrix.md` 里引用它们的历史条目只表示当时的运行证据，不能当作当前代码的验收。当前三语同形的证据是各语言原生全量套件、参考层检查与独立审查；不要用「重跑共同检查」来描述未运行的验证。

移植某个检查到当前代码是独立工作：需要先有对应的夹具服务，再让检查驱动它。0.1.0 原型阶段未安排。
