# Solaris Agent for TypeScript

Node.js 24 或更新版本。四类 channel、HTTP、工具/MCP 和阻塞压缩遵循根目录的 [OpenSpec](../openspec/)。

```sh
npm ci
npm test
npm run build
```

构建后 SDK 入口为 `dist/src/index.js`，包 exports 同时提供 TypeScript 类型声明。在本 package 内可用 `import { createAgentServer, defineGenerationChannel } from 'solaris-agent'`；其他本地应用可以依赖本目录。`npm pack` 会先构建。当前包不发布到公共 registry。

装配、BYOK 环境变量、SDK/HTTP 调用、Docker 与故障验证见[开发文档](../docs/development.md)。`npm start` 启动最小 `text` channel；业务应用自行提供 channel、认证授权与工具。各语言按同一行为规格验收，但持久化编码是实现细节，不承诺互开数据卷。
