# `scripts/` 打包验证脚本

## 文件说明

- `check-package.py`：从隔离临时目录构建 `solaris-agent` wheel，校验包元数据（与 `pyproject.toml` 对齐，当前 `0.18.0`）、新增模块（`llm/projection.py`、`runtime/collaboration/close.py`、`runtime/collaboration/configure.py`）、零运行期强依赖与全部 8 份打包提示词资产（含 `runtime/task-board.md`），在源码外新建虚拟环境安装并仅通过 `solaris_agent` 公开根入口完成端到端 Layers 1–5、`v0.6.0`–`v0.17.0` 及 `v0.18.0`（`RESERVED_TOOL_NAMES` 含 `conversation_configure` 与 `route_handoff`、`Profile.delegation.allowConfigure`、`Profile.context.compaction.{maxOutputTokens,effort}`、三态 `SpawnResolution`、`create_session` 跨模型自动降级、`conversations.configure()` / `handle.configure()` 与第 18 类 `conversation_binding` 事件及 `snapshot` 模型/强度字段）消费验证。
