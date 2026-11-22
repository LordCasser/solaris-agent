# `scripts/` — TypeScript 分发包边界检查

本目录存放发布前的分发产物自检脚本，用于在**脱离仓库源码树的独立临时目录**中安装并消费 `npm pack` 生成的实际 tarball，验证 `solaris-agent` TypeScript 包的导出边界、运行时资源完整性与类型声明。本目录脚本不随 npm 包分发（`package.json` 的 `files` 仅包含 `dist/src` 与 `LICENSE`）。

## 验证链路

```text
src/ + test/ + openspec/             仓库源码与测试（不进入发布包）
  ↓ npm run build（由 prepack 触发）
dist/src/                            编译后的 JS / .d.ts 与 core/prompts/ 提示词资产
  ↓ npm pack --json --pack-destination <tmp>
solaris-agent-<version>.tgz          实际 npm 分发产物
  ↓ npm install <tarball>（独立临时目录）
<tmp>/node_modules/solaris-agent/    外部消费者实际安装的内容
  ↓ ESM 运行时导入 + tsc --strict     验证运行期执行闭环与严格类型检查
```

## 运行方式

需使用 Node.js >= 24，且已在 `typescript/` 目录下完成 `npm ci`：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm run test:package
```

## 文件说明

- [check-package.mjs](check-package.mjs)：`npm run test:package` 的执行脚本，依次完成以下五步断言（任一步骤失败均打印具体条目并以非零状态码退出）：
  1. **构建与打包**：在临时目录执行 `npm pack --json --pack-destination`，核对产出的 `.tgz` 文件名与 `package.json` 的 `name`、`version` 完全一致。
  2. **归档条目白名单核验**：直接解析 `.tgz` 内部的 tar 文件头（支持 POSIX ustar 与 pax/GNU 长路径），断言归档内仅包含 `package/dist/src/**`、`package/package.json`、`package/README.md` 与 `package/LICENSE`，严禁混入 `src/`、`test/` 或 `openspec/` 源码，并确认 `dist/src/core/prompts/` 下的三份提示词 Markdown 资产均在包内。
  3. **源码外独立安装**：在临时消费者目录执行 `npm install --omit=dev --ignore-scripts`，验证安装后的 `node_modules/solaris-agent` 结构完整。
  4. **ESM 运行时端到端消费**：在临时目录运行仅从 `"solaris-agent"` 根入口导入的 `consumer.mjs`：通过 `import.meta.resolve` 确认模块解析自临时目录自身的 `node_modules`，覆盖 generation 冷重开幂等、交互式 `read_artifact` 续读与撤权、压缩召回（`recall`）主链、延迟工具发现（`search_tools`）主链及按需技能发现（`discoverableSkills`、`search_skills`/`load_skill`、撤权零泄露与删盘冷重开幂等）主链。同一临时目录还运行同轮打断的存活子调查与未认领冷恢复用例。
  5. **TypeScript 严格类型消费**：在临时目录生成 `consumer-types.ts`，使用 `--noEmit --strict --traceResolution` 运行 `tsc`，确认类型声明完全解析自消费者 `node_modules/solaris-agent/dist/src/index.d.ts`，未回退读取仓库源码树。
