# Solaris Agent monorepo

- `main` 维护可复用的云端 agent SDK；领域应用、业务客户端和前端由应用自行装配。
- 原生实现位于一级 `typescript/`、`rust/`、`python/`。根目录 `openspec/` 和 `docs/` 是共同合同，不按语言复制规格。
- 先读共享 spec 和对应实现，再改代码。设计文档中的未来能力不等于本次交付范围。
- 每个 OpenSpec change 的 tasks 须逐语言列出实现与失败/恢复验证。三种语言均完成后，才可宣称跨语言完成并归档。
- 新行为在三种语言同步落地。语言 API 遵循各自惯例；公开 HTTP 资源、字段和可观察的执行语义保持一致。
- `docs/implementation-matrix.md` 记录已有 change 的补齐进度。历史归档任务是当时 TypeScript 的验收记录，不应改写为其他语言已经通过。
- 保持最小闭环；不加无关兼容层、产品依赖或假设性的防御包装。优先标准库、成熟 runtime 和官方 SDK；MCP 等可选依赖按需安装。
- 对抗性验证持久接纳、幂等、当前授权、停止优先级、冻结请求、工具配对和显式恢复。受控测试与真实联调分别记录。
- 确定性、简单子任务使用 Luna 子代理。Rust 验证结束及时清理本项目 `target/`，保留锁文件，不清理全局依赖缓存。

验证入口：`cd typescript && npm test`；`cd python && .venv/bin/python -m pytest -q tests`；`cd rust && cargo test`（可选 MCP 用 `--features mcp`）。
