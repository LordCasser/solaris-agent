# `scripts/` 打包验证脚本

## 文件说明

- `check-package.py`：从隔离临时目录构建 `solaris-agent` wheel，校验包元数据（与 `pyproject.toml` 对齐，当前 `1.1.0`）、重构及新增模块（`llm/estimate.py`、`runtime/tools/mcp_client.py`、`runtime/tools/mcp_tool.py`、`runtime/tools/image_artifact.py`、`runtime/collaboration/terminate.py`、`runtime/execution/commit_batches.py`、`runtime/execution/recovery_hitl.py`、`observation/artifacts.py`、`session/directive_validate.py`、`session/drain_resume.py`、`session/stop_settlement.py`、`session/configure.py`、`session/spawn.py`、`server/session_readonly.py`、`server/session_lifecycle.py`，并断言已移除 `records/synthetic.py`、`definitions/mcp_client.py`、`definitions/mcp_tool.py`、`runtime/collaboration/close.py`）、零运行期强依赖与全部 8 份打包提示词资产，在源码外新建虚拟环境安装并仅通过 `solaris_agent` 公开根入口完成端到端延迟工具检索、精确准入及恢复与 Layers 1–5、`v0.6.0`–`v0.20.0` 消费验证，并提取编译（`ast.parse` + `compile`）`python/README.md` 与 `python/README.zh-CN.md` 全部 Python 代码块，核验其中自 `solaris_agent` 导入的全部符号均真实存在于已安装的 wheel 包中。
