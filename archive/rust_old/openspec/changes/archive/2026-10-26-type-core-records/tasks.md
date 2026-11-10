# Rust 模型 attempt 闭环实施与验证

- [x] 审查共享快照及阻塞存储边界，列出持久记录、状态及跨记录不变量。
- [x] 选择模型 attempt 的最小闭环，明确 serde 映射、未知扩展及缺失语义，补本地 spec delta。
- [x] 采样、重试、usage 更新和摘要剩余额度采用唯一工作类型；通用 JSON journal 仍为唯一权威账本。
- [x] 验证旧 wire fixture、未知字段往返、缺/坏必需字段、非法终态/错误组合、key 一致性与拒绝不发布。
- [x] 对抗审查 optional flattened enum 吞错及 extra 覆盖 typed 错误字段，补反例并验证新值由枚举唯一持有。
- [x] 验证累计 usage 覆盖、缺失保持未知；原冻结请求、权限/停止竞争、恢复、工具配对和摘要来源全套回归通过。
- [x] 运行 Rust 全 feature 测试与示例检查，更新 current spec 和本地架构证据。
- [x] 完成源码与失败路径审查、三语言共同 HTTP/SSE/中断恢复比较，验收归档。

## 最终受控验证

在 `rust/` 执行：

- `CARGO_BUILD_JOBS=2 cargo test --locked --all-features`：78 项通过（存储隔离基线 73 项 + 4 项 attempt 单元测试 + 1 项生产 usage 集成测试）。
- `CARGO_BUILD_JOBS=2 cargo check --locked --examples --all-features`：通过。
- `CARGO_BUILD_JOBS=2 cargo build --locked --example server`：通过；该默认 feature 二进制参与最终共同 HTTP 与中断恢复验证。
- `cargo fmt --check`、仓库根 Rust 范围 `git diff --check`：通过。
- `openspec validate --all --strict --no-interactive`：3/3 通过；18 个 Rust Markdown 文件相对链接检查通过。

新增静态旧 wire 形状 fixture 为 `tests/fixtures/model-attempt-v1.jsonl`，仅代表受控持久格式证据；不是实采用户卷或真实 provider/IAM 联调。必需字段、终态字段组合及 key 一致性拒绝是本次明确加强的损坏持久记录边界，合法 JSONL/HTTP 和共同 schema 不变。其他核心记录保持原 JSON；没有宣称全部 core 类型化。

## 共同验收与归档

2026-10-26：完成独立源码与对抗性审查；最终三语言 HTTP/SSE/SIGKILL 联测通过，13 组稳定可观察结果一致，包含观察断开、成功与取消顺序、截断输出、完成后中断不重采样和在途中断沿冻结请求恢复。证据与范围见[根实施矩阵](../../../../../docs/implementation-matrix.md#语言原生架构调整2026-10-26)。本地模型 fixture 不代表真实 provider/IAM 或所有 channel 的等价证明。current spec 已合并，使用 `openspec archive --skip-specs` 独立归档，不重复应用 delta。

归档后 `openspec validate --all --strict --no-interactive` 通过 current spec 1/1，`openspec validate --archived --strict --no-interactive` 通过归档 3/3；18 个 Rust Markdown 文件、94 个本地链接检查及 Rust 范围 `git diff --check` 通过。
