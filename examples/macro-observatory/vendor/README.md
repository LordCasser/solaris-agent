# 示例本地消费的 SDK 打包产物（`vendor/`）

本目录存放 `macro-observatory` 示例应用作为生产依赖安装的 `solaris-agent` 标准 `npm pack` 打包产物（`solaris-agent-0.1.0.tgz`）。示例仅从 `solaris-agent` 包根入口导入公开 API，通过 `package-lock.json` 锁定 tarball 完整性，不对仓库 `../../typescript/src` 产生运行时相对路径依赖。

## 当前固定基线

- **包文件名**：`solaris-agent-0.1.0.tgz`
- **源码基线**：工作区提交 `6ec62d6`（`typescript/` 标准构建后执行 `npm pack`，未人工修改包内文件）
- **SHA-256**：`01de99062e1ee35d804043bf34c59bbd25756c60dcc71aafa0bc1f6f94803b1b`
- **验收状态**：`typescript/` 源码测试通过；本示例 `npm run check`、`npm test`（119 项）与 `npm run test:package`（119 项）全部通过。

## 刷新本地 SDK 包的步骤

当需要将示例应用的 SDK 依赖更新至新的 `typescript/` 构建产物时，在仓库根目录按顺序执行以下命令：

```sh
npm --prefix typescript run build
npm pack ./typescript --pack-destination examples/macro-observatory/vendor
cd examples/macro-observatory
npm uninstall solaris-agent --ignore-scripts
npm install --save-exact ./vendor/solaris-agent-*.tgz --ignore-scripts
npm run check
npm test
npm run test:package
```

更新后请同步记录对应的源码提交哈希与新包的 SHA-256 摘要。当 `solaris-agent` 发布至外部 npm registry 后，可直接改为安装明确语义化版本号。
