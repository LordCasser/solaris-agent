# Rust 实施与验证

- [x] 确认共享快照前置 change，枚举同步文件路径与锁归属。
- [x] 用真实 FIFO replay 量化单线程阻塞，审查并选择 Tokio owned guard + blocking pool，更新本地 spec delta。
- [x] 隔离服务目录、重放、修尾、提交、关闭、附件及 async 列表/恢复枚举，保持 session 顺序及取消后所有权。
- [x] 审查新增 await：最终锁复核 epoch/close generation、timer 安装与 delta；全局 registry 不跨重放等待持锁。
- [x] 对抗验证并发公开 open、timer、同 key 单 writer、同 session 次序、取消/close、迟到提交、fault/部分写入、修尾及附件配对；既有权限与恢复回归通过。
- [x] 记录最终全 feature 测试、示例构建、fmt、OpenSpec strict 结果，完成统一行为比较与审查。
- [x] 完成源码与失败路径审查、三语言共同 HTTP/SSE/中断恢复比较，验收归档。

## 本轮受控验证

在 `rust/` 执行：

- `CARGO_BUILD_JOBS=2 cargo test --locked --all-features`：73 项通过（原 68 项回归 + 4 项 core storage + 1 项部分写入）；现有 workflow 测试增强为大附件闭环。
- `CARGO_BUILD_JOBS=2 cargo test --all-features --lib -- --nocapture`：6 项通过；同步 FIFO 约 105ms，隔离后公开 open/timer/并发 load 约 12ms。
- `CARGO_BUILD_JOBS=2 cargo check --locked --examples --all-features`：通过。
- `CARGO_BUILD_JOBS=2 cargo build --locked --example server`：通过；该默认 feature 二进制参与最终共同联测。
- `cargo fmt --check`、Rust 范围 `git diff --check`：通过。
- `openspec validate --all --strict --no-interactive`：3/3 通过；18 个 Rust Markdown 文件相对链接检查通过。

没有新增真实 provider/IAM、生产磁盘或主机断电验收。存储隔离阶段的 73 项测试记录保持原计数；后续 attempt 闭环完成后 Rust 最终全 feature 78 项通过。

## 共同验收与归档

2026-10-26：完成独立源码与对抗性审查；最终三语言 HTTP/SSE/SIGKILL 联测通过，13 组稳定可观察结果一致，包含观察断开、成功与取消顺序、截断输出、完成后中断不重采样和在途中断沿冻结请求恢复。证据与范围见[根实施矩阵](../../../../../docs/implementation-matrix.md#语言原生架构调整2026-10-26)。本地模型 fixture 不代表真实 provider/IAM 或所有 channel 的等价证明。current spec 已合并，使用 `openspec archive --skip-specs` 独立归档，不重复应用 delta。

归档后 `openspec validate --all --strict --no-interactive` 通过 current spec 1/1，`openspec validate --archived --strict --no-interactive` 通过归档 3/3；18 个 Rust Markdown 文件、94 个本地链接检查及 Rust 范围 `git diff --check` 通过。
