## 1. TypeScript 包边界

- [x] 将 MCP client 改为 optional peer 与 devDependency，更新锁文件。
- [x] 根导出移除 MCP；增加独立 MCP 子路径及类型导出；更新 MCP 测试导入和 Docker 配方。

## 2. TypeScript 对抗性验证

- [x] 真实 tarball 在干净目录 `--omit=dev` 安装后没有 MCP，根 SDK/HTTP/协议运行导入与公共声明编译成功。
- [x] 无 MCP 时子路径明确失败；显式安装 MCP 后子路径和声明可用。
- [x] 完整 `npm test` 通过，含 MCP schema 变化、取消、未知结果恢复和工具配对回归。
- [x] 类型检查、当前与 delta OpenSpec strict、文档链接通过，记录准确测试数与未执行范围。

## 3. 文档与规格

- [x] 更新 TypeScript 当前规格、README 与架构/开发指南，移除已解决的静态 MCP 债务。
- [x] 记录验证证据后归档本独立 change；不改根共同合同或历史验收。
