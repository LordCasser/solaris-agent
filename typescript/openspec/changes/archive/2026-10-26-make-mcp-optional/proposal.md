# 将 MCP 依赖移至可选子路径

## Why

根入口静态导出 mcp.ts，包又将官方 MCP client 列为运行依赖。仅使用 core、HTTP 或 Chat Completions 的应用也必须安装并加载 MCP，与按需安装可选集成的架构方向冲突。

## What Changes

- 根入口只导出通用 SDK；MCP 定义及配置类型改从 `solaris-agent/mcp` 导入，不保留兼容重导出。
- MCP client 改为 optional peer dependency，开发及测试通过 devDependency 安装。
- 对真实打包产物做无 MCP 安装、根入口执行、公共类型编译与显式 MCP 安装验证；调整测试导入、Docker 配方和语言文档。

## Impact

仅 TypeScript 的包边界与作者导入路径改变。共同 HTTP、授权、工具配对、取消及恢复语义不变；对应根 tool-conversations 与 multilanguage-sdk，不要求其他语言使用同一包结构。OpenAI SDK 迁移与 core 拆分另案记录。
