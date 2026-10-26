# TypeScript 可选 MCP 包边界

根 SDK 的运行和声明依赖图不得经过 mcp.ts。package exports 增加 `./mcp` 的 JS 与声明入口，移除 index.ts 的 MCP 导出；mcp.ts 继续静态使用官方客户端，只在应用明确导入子路径时加载。

`@modelcontextprotocol/client` 保留精确版本 2.3.1，转为 optional peer，并列为开发依赖供源码构建与受控测试使用。npm 标准机制负责缺省不安装可选 peer；不增加动态 import、安装器、兜底实现或重试包装。Ajv 仍是原生工具调用所需的运行依赖。

打包验收使用临时消费目录，安装 tarball 时 `--omit=dev`，禁止借用仓库 node_modules；先证明没有 MCP 包且根入口可运行、消费者能编译根公开类型，再证明子路径在未安装 MCP 时明确失败，显式安装 MCP 后可导入并构造工具。开发测试仍经公开子路径运行 MCP fixture，覆盖 schema 变化、tools/list_changed、取消及不隐式重发。已有故障恢复测试继续覆盖 safe/never 和未知动作。

Docker 构建仍安装开发依赖并测试，prune 后验证根入口可加载；最小演示镜像不携带 MCP。需要 MCP 的应用显式安装 peer 并装配子路径。

## 2026-10-26 执行证据

- `npm test`：182 项通过，0 失败；MCP 测试经公开子路径导入，包含 schema 变化、tools/list_changed、取消不重发，以及原 safe/never 未知动作恢复和证据配对回归。
- `npm run test:package`：1 项通过，0 失败。真实 tarball 在独立临时消费者以 `--omit=dev` 安装；确认 MCP 不存在、根入口执行 generation fixture、HTTP/协议导入、消费者严格类型检查均通过；未装 MCP 时子路径标准解析失败，显式安装 2.3.1 后运行及类型通过。临时目录自动删除。
- `npm run check` 通过。`openspec validate --all --strict` 在归档前为 4/4 通过，包含当前规格与三个独立 change。
- 未构建 Docker 镜像、未做真实 provider/MCP/IAM 联调。Docker 配方更新了 prune 后根导入检查，当前最小服务入口的执行代码未改。

首次消费者类型 fixture 误将 `ToolConfig` 写成无泛型参数，编译按公共声明正确拒绝；改成 `ToolConfig<Json, Json>` 后重新完整通过。该失败不涉及 SDK 行为修复。
