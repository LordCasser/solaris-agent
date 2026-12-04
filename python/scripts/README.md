# `scripts/` 打包验证脚本

## 文件说明

- `check-package.py`：从隔离临时目录构建 `solaris-agent` wheel，校验包元数据（与 `pyproject.toml` 对齐，当前 `0.19.0`）、新增模块（`records/runtime_event.py`、`records/delegation.py`、`surface/binding_fallback.py`、`runtime/collaboration/delegate.py`、`runtime/collaboration/settlement.py` 并断言已移除 `records/synthetic.py`）、零运行期强依赖与全部 8 份打包提示词资产，在源码外新建虚拟环境安装并仅通过 `solaris_agent` 公开根入口完成端到端 Layers 1–5、`v0.6.0`–`v0.18.0` 及 `v0.19.0`（`SESSION_SCHEMA_VERSION == 7`、`RESERVED_TOOL_NAMES` 含 `conversation_delegate`、`RUNTIME_EVENT_KINDS`/`PERSISTENT_RUNTIME_EVENT_KINDS`/`TRANSIENT_RUNTIME_EVENT_KINDS`/`SidebandCommit` 导出与内部快照/投影符号零根泄露、原生 `role: "event"` `delegation_assigned`/`delegation_settled`、`conversation_delegate` 专属轮、`usage-statistics@0.4.0`、`update_limits({"maxSessionTokens": None})`、`server.model_defaults()`［暴露 `fallbackEffort` 无 `effectiveDefaultEffort`］与 `DEFAULT_BINDING_FALLBACK`）消费验证。
