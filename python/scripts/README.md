# scripts/:发布前包检查

## 用途:

存放不进入 wheel、也不属于 SDK 运行时或公共 API 的发布前本地检查脚本。

## 架构位置与职责边界:

- 位于 Python 分包的发布链路末端:`pyproject.toml` 声明元数据 → 构建 wheel → 在源码目录之外安装并消费实际产物。
- 只验证本语言包自身的分发面;共同行为与跨语言验收仍以根 [openspec](../../openspec/) 合同为准。
- 不发布 registry、不创建 tag、不更新 `uv.lock`;本地打包与消费通过不构成正式发布。

## 当前功能:

- `check-package.py` 从临时副本构建 wheel(不污染 `src/`、`build/` 或仓库目录),检查 wheel 条目与 `METADATA`,再装入全新 venv,用只依赖公开入口的 consumer 验证 generation 完成与同 `requestId` 冷开重放:
  - 默认模式断言未安装 `mcp`,并确认 consumer 导入的 `solaris_agent.__file__` 位于该 venv 的 `site-packages`;
  - `--mcp` 模式安装 `wheel[mcp]`,确认 `mcp` 可导入且 `define_mcp_tools` 可从公开入口声明工具源(不启动连接);
  - wheel 检查覆盖版本、README 长描述、许可证文件与 `METADATA` 许可信息、Repository URL、classifier、可选依赖名称与版本,以及不得进入分发的 `tests/`、`examples/`、`__pycache__`、`.env`;
  - 失败以非零退出并指出具体断言;成功只打印一行 wheel 名称、版本和 consumer 模型调用计数。
  - `build` 是开发工具,不是运行时依赖;`--mcp` 安装在本机 pip 无缓存时需要网络。
- 当前 setuptools 对 `project.license` 表、`tool.setuptools.license-files` 和许可证 classifier 给出弃用警告。0.1.0 按已确认的发布决定保留这些形式,检查以实际 setuptools 输出为准。

```bash
cd python
.venv/bin/python scripts/check-package.py
.venv/bin/python scripts/check-package.py --mcp
```

## 文件:

- `check-package.py`:上述 wheel 构建、元数据/条目检查、临时 venv 安装与源码外 consumer 验证的唯一实现。
