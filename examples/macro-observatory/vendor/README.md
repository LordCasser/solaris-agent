# 示例使用的 SDK 包

`solaris-agent-0.1.0.tgz` 是 TypeScript SDK 源码经标准 `npm pack` 生成的原始包，没有修改包内产物。示例仅从 `solaris-agent` 公开入口导入，锁文件固定本地包完整性；没有对仓库核心源码的运行时相对依赖。

2026-11-11 同步基线为 main `e640d58`（含 MCP 双路注册与管理面修复、会话配置读写、skills、blocked 续行）；此前 2026-11-10 基线是 `0af0cfb`，2026-10-31 基线是 `cd49e18`。包由该提交的 `typescript/` 重新构建后打包，示例用自己的 `src/macro/protocol.ts` 做流式输出预算，只从 `solaris-agent` 公开入口导入。

- 版本：`0.1.0`（首次正式发布前保持初始版本）
- SHA-256：`e2dead99458bc8fe9e44030963daa7fb7719f4c7b6135ba984c3e97a603b7cda`
- 示例验收：`npm run check`、`npm test`（117 项）和 `npm run test:package` 通过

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
