# 实施与对抗验收

## 1. 共同合同和版本
- [x] 1.1 定义公共包边界与独立消费合同，保留既有 schema、HTTP 和恢复语义。
- [x] 1.2 三语言包与锁文件保持 0.1.0，README 映射及首次发布前不递增规则一致。
- [x] 1.3 添加版本/schema 检查与 CI 打包验证，不配置外部自动发布。

## 2. TypeScript
- [x] 2.1 收敛公共工厂、句柄类型与显式导出，隔离原选项容器。
- [x] 2.2 全量及包消费验证，覆盖原选项突变、默认/MCP 和不同业务装配；`npm test` 182/182、`npm run check`、`npm run test:package` 1/1 通过，见 [TypeScript 开发指南](../../../../typescript/docs/development.md)。

## 3. Python
- [x] 3.1 私有运行态与独立装配快照，保留原执行所有权；补齐 workflow 上下文的内部控制字段边界。
- [x] 3.2 全量及 wheel 消费验证，覆盖原定义突变、重开/去重和不同业务装配；全量 118 项通过，从标准 sdist 构建 wheel 后独立安装消费通过，默认及 MCP extra 均已验证。见 [Python 验证记录](../../../../python/docs/validation.md)。

## 4. Rust
- [x] 4.1 内部模块私有，公开 trait 所需类型由根导出，保留内部故障测试。
- [x] 4.2 默认 80 项、全 feature 84 项（含 3 个编译失败文档测试）、默认及全 feature examples、server 构建、fmt 通过；外部 crate 默认 2 项/MCP 3 项消费通过，见 [Rust 开发指南](../../../../rust/docs/development.md)。

## 5. 共同复核
- [x] 5.1 对抗性审查三语言边界，处理原定义别名、workflow 控制状态及消费者验证缺口；记录于 [SDK 审查](../../../../docs/native-sdk-audit.md)，未混入新的独立架构重构。
- [x] 5.2 最终三语言 HTTP 13 组结果一致；版本/schema 与正确 tag 检查通过、错误 tag 按预期失败；根层/语言层 strict 与 Markdown 文件链接/围栏检查通过。
- [x] 5.3 更新 [共同验收记录](../../../../docs/implementation-matrix.md)，合入公共包边界合同；实际 tarball、wheel/sdist、crate 保留在忽略目录 `dist/sdk/`，清理本项目 Rust target（5.9 GiB），保留锁文件和全局缓存。

CI 工作流及产物命令已本地审查，未运行远端 GitHub Actions 或发布到 registry。版本全部保持初始 0.1.0。根 spec 已在验收后合并，归档使用 `--skip-specs` 避免重复应用增量。

归档后的当前根/语言规格共 10 项 strict 校验通过，根目录 `openspec validate --archived --strict --no-interactive` 的 7 项归档任务完成检查通过。176 篇 Markdown 的 822 个本地文件链接与代码围栏检查通过，`git diff --check` 无错误。
