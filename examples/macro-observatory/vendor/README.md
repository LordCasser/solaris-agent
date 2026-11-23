# 示例本地消费的 SDK 打包产物（`vendor/`）

本目录存放 `macro-observatory` 示例应用作为生产依赖安装的 `solaris-agent` 标准 `npm pack` 打包产物（`solaris-agent-0.3.0.tgz`）。示例仅从 `solaris-agent` 包根入口导入公开 API，通过 `package-lock.json` 锁定 tarball 完整性，不对仓库 `../../typescript/src` 产生运行时相对路径依赖。

## 当前固定基线

- **包文件名**：`solaris-agent-0.3.0.tgz`
- **源码基线**：工作区提交 `9da53da`，由 `typescript/` 标准构建后执行 `npm pack` 生成。
- **SHA-256**：`cc8d28c91766b423e003083c25aa4596821033c652c50e45b4a33e2bc62245ed`
- **示例验收**：`npm run check` 通过。`npm test` 与 `npm run test:package` 各 120 项通过、1 项按环境门控跳过。隔离安装的 SDK 运行时变更也会改变 `macroImplementationHash`。
- **真实模型验收**：`opencode-go/glm-5.3-flash` 在一个小时轮中调用 `macro_snapshot` 一次，读取三页至 `done=true`，报告通过格式及证据校验。运行步骤见[示例 README](../README.md#真实模型单轮冒烟)。

## 刷新本地 SDK 包的步骤

当需要将示例应用的 SDK 依赖更新至新的 `typescript/` 构建产物时，在仓库根目录按顺序执行以下命令：

```sh
npm --prefix typescript run build
npm pack ./typescript --pack-destination examples/macro-observatory/vendor
cd examples/macro-observatory
npm uninstall solaris-agent --ignore-scripts
npm install --save-exact ./vendor/solaris-agent-0.3.0.tgz --ignore-scripts
npm run check
npm test
npm run test:package
```

升级到后续版本时，将安装命令中的文件名替换为新生成的 tarball，核对旧包名称并从 `vendor/` 移除旧包，同时记录源码提交与新包的 SHA-256 摘要。当 `solaris-agent` 发布至外部 npm registry 后，可直接改为安装明确语义化版本号。
