# 跨语言检查与发布核对脚本

`scripts/` 目录包含当前可运行的发布基线检查、参考 HTTP 交付层跨语言对照脚本、提交者断言 MCP 回归端点，以及 2026-11-02 原生重写前留存的历史契约夹具脚本。

## 当前可运行脚本

| 脚本 | 用途 | 运行命令 |
|---|---|---|
| [check-release.py](check-release.py) | 核对根 `README.md` 与 `README.zh-CN.md` 根规格基线与共同 schema 映射一致、四语言（TypeScript / Python / Rust / Go 含 `go/mcp` 与 `go.work`）manifest/锁文件与根基线 `MAJOR.MINOR` 对齐（支持各语言独立 `PATCH` 及 `vX.Y.Z` / `<lang>/vX.Y.Z` 标签核验）、各 spec 的 schema 声明及 5 目录 `LICENSE` 一致性 | `python/.venv/bin/python scripts/check-release.py [--tag v1.1.0 \| --tag typescript/v1.1.1 \| --tag go/v1.1.0]` |
| [check-http-contract.py](check-http-contract.py) | 启动三语言 `examples/` 中的参考 HTTP 服务，对拍 17 组 HTTP/SSE 与进程恢复结果，覆盖同轮原位打断、手动压缩与控制互斥 | `PATH=/opt/homebrew/bin:$PATH python3 scripts/check-http-contract.py python typescript rust` |
| [submitter-mcp-fixture.py](submitter-mcp-fixture.py) | 回归用 stdio MCP 端点。`register` 核验提交者断言并在 sqlite 事务中记录一条明细；`echo` 确认默认调用没有身份注入 | `python3 scripts/submitter-mcp-fixture.py <db-path>` |

### `submitter-mcp-fixture.py`

按行交换 JSON-RPC，stdin 关闭后进程退出。成功正文固定为 `{"status":"recorded","receiptId":"<callRef>"}`；无效、篡改或同一 `(session_id, call_ref)` 与已记录的 `request_id`、提交者或 arguments 不一致时返回固定 `isError`，且不写入。同一 session 的不同 `call_ref` 各记一行。两者都不回显提交者或令牌。

令牌格式是 `<base64url(JSON utf-8, 无填充)>.<hex HMAC-SHA256>`。密钥为 ASCII `solaris-submitter-fixture`，签名输入是前半段 Base64url 的 ASCII，不是原始 JSON。解析后要求 `audience=fixture:register`、`tool=register`、`exp` 为严格未来的整秒、`sessionId` / `requestId` / `callRef` 非空、`submitter.namespace=chat-test`，并且 `arguments` 与实收对象相等。相同 `(session_id, call_ref)` 且 `request_id`、提交者与 arguments 都相同的记录在同一事务里去重。

```sh
sqlite3 <db-path> 'SELECT session_id, call_ref, request_id, submitter_id, arguments_json FROM registrations;'
```

### 运行 `check-http-contract.py` 的前置构建

`check-http-contract.py` 检验的是「按 `examples/` 参考实现包装 HTTP/SSE 的宿主在三种语言下呈现相同的可观察行为」。运行前需先编译 TypeScript 与 Rust 示例（TypeScript 要求 Node.js >= 24）：

```sh
cd typescript && PATH=/opt/homebrew/bin:$PATH npm run build
cd ../rust && cargo build --locked --example http_server
cd .. && PATH=/opt/homebrew/bin:$PATH python3 scripts/check-http-contract.py python typescript rust
```

### 各语言源码外包消费检查

包边界与独立安装消费由各语言目录下的 `check-package` 脚本负责：

| 语言 | 运行命令 | 验证内容 |
|---|---|---|
| TypeScript | `PATH=/opt/homebrew/bin:$PATH npm --prefix typescript run test:package` | `npm pack` 产物白名单、临时目录安装、ESM 运行时调用、`tsc --noEmit --strict` 类型声明解析 |
| Python | `python/.venv/bin/python python/scripts/check-package.py [--mcp]` | wheel 构建与元数据校验、独立 venv 安装、默认无 `mcp` 依赖与 `--mcp` 扩展声明、冷开幂等重放 |
| Rust | `python/.venv/bin/python rust/scripts/check-package.py` | `cargo package --locked` 白名单校验、解包 `.crate`、源码外独立 consumer crate 编译与运行 |
| Go | `python3 go/scripts/check-package.py [--mcp]` | 源码外独立 Go 模块消费验证（`GOWORK=off` 核心零 MCP 依赖隔离、编译期拒绝 `go/internal/...` 与 5 项遗留符号，以及 `--mcp` 可选 `go/mcp` 子模块消费） |

## 已退役的历史契约脚本（重写前基线）

本目录其余 15 个 `check-*-contract.py` 脚本及配套 `*-fixture.md` / `*.json` 文件，在 2026-10 阶段用于驱动重写前的三语言测试夹具程序。2026-11-02 启动三语言原生重写后，旧夹具程序已随旧实现归档（原 `archive/` 目录，现已历史清理），这些脚本在当前工作树上不再直接运行：

| 历史脚本 | 原驱动的已归档夹具程序 |
|---|---|
| `check-timeline-contract.py` | `python/scripts/timeline-contract-server.py`、`typescript/dist/test/timeline-contract-server.js`、`rust/target/debug/examples/timeline_contract_server` |
| `check-activity-contract.py`、`check-context-contract.py`、`check-conversation-wait-contract.py`、`check-journal-contract.py`、`check-large-response-contract.py`、`check-rebind-contract.py`、`check-session-management-contract.py`、`check-storage-ownership-contract.py`、`check-tool-arguments-contract.py` | 复用 `check-timeline-contract.py` 的同一批历史夹具程序 |
| `check-configuration-contract.py`、`check-delegation-contract.py`、`check-model-usage-contract.py`、`check-workflow-contract.py`、`check-reasoning-contract.py` | 各语言重写前的 `*-runner` / `*_contract` 专用夹具程序 |

这些脚本设计的测试场景与反例已全部迁移到三语言各自的原生测试套件（`typescript/test/`、`rust/tests/`、`python/tests/`）中。[跨语言实施与验收矩阵](../docs/implementation-matrix.md) 中早期条目引用的共同脚本通过计数是当时的历史验收记录，当前代码的三语言一致性以原生测试套件、源码外包消费与 `check-http-contract.py` 为准。
