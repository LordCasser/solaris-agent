# Solaris Agent for Python

原生 Python 运行时，要求 Python 3.11 或更新版本。它与 TypeScript SDK 共享 [OpenSpec](../openspec/)，但目前不承诺跨语言共用同一数据卷。真实 provider 联调尚未验收。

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

Python SDK 的方法使用 `snake_case`。持久化模型配置和 HTTP 请求字段按协议保留 `camelCase`。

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
