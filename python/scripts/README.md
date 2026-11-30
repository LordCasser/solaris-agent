# `scripts/` 打包验证脚本

## 文件说明

- `check-package.py`：从隔离临时目录构建 `solaris-agent` wheel，校验包元数据、零运行期强依赖与全部 8 份打包提示词资产（含 `runtime/task-board.md`），在源码外新建虚拟环境安装并仅通过 `solaris_agent` 公开根入口完成端到端 Layers 1–5、`v0.6.0`（`DefaultProtocol`、`SettleGate`、`TaskBoard`、`resolve_spawn_metadata`、`fork_session`）、`v0.7.0`（`StorageOptions`、默认中性 `.lock` + `'per-session-dir'` 布局与 `lock_scope="session"` 并发/争用）与 `v0.8.0`（`update_surface`、`ToolGroupUpdate`、`list_tools`、`set_overrides`、`probe(tools_mode="disabled")`）消费验证。
