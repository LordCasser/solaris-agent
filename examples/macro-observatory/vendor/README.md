# 示例使用的 SDK 包

`solaris-agent-0.1.0.tgz` 是 TypeScript SDK 源码经标准 `npm pack` 生成的原始包，没有修改包内产物。示例仅从 `solaris-agent` 公开入口导入，锁文件固定本地包完整性；没有对仓库核心源码的运行时相对依赖。

2026-11-10 同步基线为 main `0af0cfb`（`0af0cfb6a4f6744f24909c60797c599fd5dca821`）。包字节与该提交构建的 TypeScript `dist/src` 一致，包含当前 workflow/loop、管理面和显式 rebind。示例用自己的 `src/macro/protocol.ts` 做流式输出预算，只从 `solaris-agent` 公开入口导入。此前 2026-10-31 基线是 main `cd49e18`。

- 版本：`0.1.0`（首次正式发布前保持初始版本）
- SHA-256：`f7943a937dcd5a08502a1bbe350bbb5cee345d53f81824f9ff6df64ed21b9969`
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
