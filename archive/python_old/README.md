# Solaris Agent for Python

原生 Python SDK，要求 Python 3.11 或更新版本。generation、workflow、interactive 和 loop 共用一个 `asyncio` 运行时，通过普通函数装配，不启动其他语言的服务。目前不承诺跨语言共用同一数据卷；Python 真实 provider 联调尚未验收。

- [Python 文档](docs/README.md)：原生架构、装配和验证。
- [Python 实现规格](openspec/README.md)：Python 的数据、异步执行和依赖边界。
- [根共享规格](../openspec/specs/)：三种语言共同遵守的功能、HTTP 与执行语义。
- [实施矩阵](../docs/implementation-matrix.md)：跨语言验收状态；历史归档记录保持原验收范围。

安装默认依赖（`aiohttp` 与 `jsonschema`）并运行测试：

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'
python -m pytest
```

`uv.lock` 保存包括可选依赖在内的解析；使用 uv 的环境可执行 `uv sync --locked --extra test`。

需要 MCP 工具时单独安装：

```sh
python -m pip install -e '.[mcp]'
```

interactive/workflow 的新输入与取消须显式传入 `branch_id=(await session.view())["branch"]["branchId"]`。安全点、rewind、workflow 续行和固定分支历史见 [timeline 接口](docs/timeline-branches.md)。

Python SDK 的方法使用 `snake_case`。持久化模型配置和 HTTP 请求字段按协议保留 `camelCase`。`data_dir` 由单个 server 进程独占；SDK 在同一主机上使用 OS 文件锁拒绝第二个进程同时打开同一卷，但不承诺跨主机或跨语言共卷协调。

`Channel` / `Tool` 使用 dataclass 保存 JSON 定义和部署回调；SDK 返回 `Session` / `Submission` 对象，`watch()` 是异步生成器。HTTP 交付不属于包导出；参考实现 [examples/http_server.py](examples/http_server.py) 的 `create_http_app` 返回 `aiohttp.web.Application`，使用方可复制修改。可选 MCP 入口为 `solaris_agent.mcp.define_mcp_tool`。完整接线见[开发指南](docs/development.md)。

公开 SDK 由定义函数、`AgentServer` 工厂及 session/submission/workflow 调用组成。server 的运行态和装配映射使用下划线前缀作为内部实现；构造时会复制 `Channel.config`、`Tool.spec` 和 endpoint JSON，之后改动宿主持有的定义对象不会改变已装配实例。Python 无法冻结回调闭包，宿主负责不在装配后替换其依赖实现，并通过 `implementation_hashes` 为每个已装配 channel 提供实现摘要。

用 wheel 在干净虚拟环境检查独立安装及 consumer 调用：

```sh
python -m pip install build
python scripts/check-package.py
```

脚本默认只安装 SDK 运行依赖；需要额外验证 MCP 安装时运行 `python scripts/check-package.py --mcp`。

workflow / loop 调查的 role 必须提供 `end` object JSON schema；SDK 自动装配本机 end 与完成提示。`context.investigate()` 成功返回 `ref`、`callRef` 和结构化 `candidate`，父流程通过 `context.tool_facts()` 校验已提交工具事实后再推进。大值由 `read_tool_value()` 分段读取；Session 也提供这两个只读入口，终态重开不触发执行。无工具 `request()` 保留 text 结果。配置与消费示例见[开发指南](docs/development.md)，验证范围见[验证记录](docs/validation.md)。

## 示例

受控模型的 generation 流程不访问网络，可直接运行：

```sh
python examples/generation.py
```

真实 BYOK HTTP 服务需要设置 `SOLARIS_API_TOKEN`、`SOLARIS_MODEL`、`SOLARIS_ENDPOINT`、`SOLARIS_LLM_KEY`、`SOLARIS_CONTEXT_TOKENS` 和 `SOLARIS_MAX_OUTPUT_TOKENS`，然后运行：

```sh
python examples/server.py
```

服务用固定演示身份 `local/demo-user/demo` 授权，示例 token 仅用于本地演示。生产部署应自行管理身份认证和密钥，并使用持久数据卷。

## Docker

以 `python/` 作为构建上下文：

```sh
docker build -t solaris-agent-python .
```

容器默认运行 `examples/server.py`，数据目录为 `/app/data`。
