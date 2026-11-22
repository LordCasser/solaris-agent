# `scripts/` — Python Wheel 打包产物与独立消费检查

本目录存放发布前的分发产物自检脚本，用于在**脱离仓库源码树的独立临时目录与全新虚拟环境（venv）**中构建、安装并消费实际 `.whl` 归档，验证 `solaris-agent` Python 包的文件白名单、`METADATA` 完整性与运行时闭环。本目录脚本不随 wheel 分发。

## 验证链路

```text
python/src/solaris_agent/            仓库包源码与内置提示词资产
  ↓ 复制到临时目录构建 wheel（不污染仓库 build/ 或 src/）
solaris_agent-<version>-py3-*.whl    实际 Python 分发产物
  ↓ 校验归档条目白名单、LICENSE 与 METADATA
全新临时虚拟环境（venv）pip install
  ↓ 运行独立 consumer 脚本
验证公开导出面、可选依赖隔离、生成闭环与冷重开幂等
```

## 运行方式

```sh
cd python
.venv/bin/python scripts/check-package.py
.venv/bin/python scripts/check-package.py --mcp
```

## 文件说明

- [check-package.py](check-package.py)：执行以下四阶段验证（任一断言失败均以非零退出码终止并打印具体原因）：
  1. **干净副本构建**：在临时目录构建 wheel，确保仓库目录不残留 `build/` 或额外临时产物。
  2. **归档条目与元数据核验**：检查 `.whl` 内部条目，确认包含 `solaris_agent/**` 及三份 `.md` 提示词资产、随包 `LICENSE` 与仓库根 `LICENSE` 逐字节一致、`METADATA` 中的版本、仓库 URL、许可证说明及 `optional-dependencies`（`aiohttp`、`mcp`、`dev`）准确无误，且严禁混入 `tests/`、`examples/`、`scripts/` 或 `__pycache__`。
  3. **默认零依赖独立消费验证**：在全新临时 venv 中安装 wheel（不装 `mcp`），确认 `solaris_agent.__file__` 解析自该 venv 的 `site-packages`，注入可控协议覆盖 generation 冷重开幂等、交互式 `read_artifact` 续读与撤权、压缩召回（`recall`）主链、延迟工具发现（`search_tools`）主链及按需技能发现（`discoverableSkills`、`search_skills`/`load_skill`、撤权零泄露与删盘冷重开幂等）主链。该 venv 另以 `-I` 运行同轮打断的存活子调查与未认领冷恢复用例。
  4. **可选 `--mcp` 扩展验证**：安装 `wheel[mcp]`，确认 `mcp` 依赖可正常导入且公开入口 `define_mcp_tools` 可正常声明 MCP 工具源。
