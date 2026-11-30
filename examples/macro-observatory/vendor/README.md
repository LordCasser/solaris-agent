# 示例本地消费的 SDK 打包产物（`vendor/`）

本目录存放 `macro-observatory` 示例应用作为生产依赖安装的 `solaris-agent` 标准 `npm pack` 打包产物（`solaris-agent-0.8.0.tgz`）。示例仅从 `solaris-agent` 包根入口导入公开 API，通过 `package-lock.json` 锁定 tarball 完整性，不对仓库 `../../typescript/src` 产生运行时相对路径依赖。

## 当前固定基线

- **包文件名**：`solaris-agent-0.8.0.tgz`
- **源码基线**：`solaris-agent@0.8.0`（Layers 1–5 + 多协议/多模态 + `CompletionGate` / `TaskBoard` / `forkSession` + 声明式 `storage` 布局与会话锁 + 动态 `HostSurface` 单一原子 `updateSurface`、中性 `toolPool`［默认 `locked`］、统一工具分类与枚举、三层会话覆盖栈、Layer 7 `<tool_changes>`、可配置 `sideband.toolsMode` 及严格无环 6 层 ESM 内核重分层），由 `typescript/` 标准构建后执行 `npm pack` 生成（229 个打包文件）。
- **SHA-256**：`0faca20e0d7616aa3fd58921329969a186eb22bec11b4867db8dee79cc108912`
- **示例验收**：`npm run check` 通过。`npm test` 与 `npm run test:package` 各 129 项通过、1 项按环境门控跳过。隔离安装的 SDK 运行时变更也会改变 `macroImplementationHash`。
- **真实模型验收**：提供 `test/macro-real-smoke.test.ts`（环境变量 `SOLARIS_REAL_PROVIDER=1` 启用）验证真实模型在 `macro-hourly` Profile 下调用 `macro_snapshot`、按 `read_artifact` 续读至 `done=true` 并通过 `submit_turn_output` 提交校验报告。运行步骤见[示例 README](../README.md#真实模型单轮冒烟)。

## 刷新本地 SDK 包的步骤

当需要将示例应用的 SDK 依赖更新至新的 `typescript/` 构建产物时，在仓库根目录按顺序执行以下命令：

```sh
npm --prefix typescript run build
npm pack ./typescript --pack-destination examples/macro-observatory/vendor
cd examples/macro-observatory
npm uninstall solaris-agent --ignore-scripts
npm install --save-exact ./vendor/solaris-agent-0.8.0.tgz --ignore-scripts
npm run check
npm test
npm run test:package
```

升级到后续版本时，将安装命令中的文件名替换为新生成的 tarball，核对旧包名称并从 `vendor/` 移除旧包，同时记录源码提交与新包的 SHA-256 摘要。当 `solaris-agent` 发布至外部 npm registry 后，可直接改为安装明确语义化版本号。
