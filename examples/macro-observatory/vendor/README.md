# 示例使用的 SDK 包

`solaris-agent-0.1.0.tgz` 是 TypeScript SDK 源码经标准 `npm pack` 生成的原始包，没有修改包内产物。示例仅从 `solaris-agent` 公开入口导入，锁文件固定本地包完整性；没有对仓库核心源码的运行时相对依赖。

2026-11-15 同步基线为当前工作区 `6ec62d6`（`typescript/` 标准构建后 `npm pack`，未改包内产物）。此前 2026-11-12 基线是 `22d9f6f`（SHA-256 `4d8148496c5e64aa01cc2e49c3ebecb011627abb3d017d8413405dc0d02d672a`），2026-11-11 基线是 `2fa284b`，2026-11-10 基线是 `0af0cfb`，2026-10-31 基线是 `cd49e18`。示例仍用自己的 `src/macro/protocol.ts` 做流式输出预算，只从 `solaris-agent` 公开入口导入。公开入口仍是 11 个值导出；本次新增 `AgentServerHandle`、`SessionHandle`、`SubmissionHandle` 类型导出并把 `WorkflowContext` 改为纯类型导出，没有改应用调用点。

- 版本：`0.1.0`（首个正式发布基线；此示例固定 2026-11-15 的包消费基线，不随发布自动更新）
- SHA-256：`01de99062e1ee35d804043bf34c59bbd25756c60dcc71aafa0bc1f6f94803b1b`
- SDK 源码验收：`typescript/` 下 2604 项测试通过。示例验收：`npm run check`、`npm test`（119 项）与 `test:package`（119 项）通过。

从仓库根目录重新生成：

```sh
npm pack ./typescript --pack-destination examples/macro-observatory/vendor
cd examples/macro-observatory
npm uninstall solaris-agent --ignore-scripts
npm install --save-exact ./vendor/solaris-agent-0.1.0.tgz --ignore-scripts
npm run check
npm test
npm run test:package
```

更新时记录明确源码提交/开发基线与新SHA-256。当前本地包消费不表示已经发布到registry；正式发布后改用明确的发布版本。
