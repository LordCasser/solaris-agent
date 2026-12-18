# TypeScript 分发包与调度基准验证脚本

本目录提供源码外 tarball 打包消费验证脚本（[check-package.mjs](check-package.mjs)）以及异步工具调度基准探测脚本。本目录不随 npm 包分发（`package.json` 的 `files` 仅包含 `dist/src` 与 `LICENSE`）。

## 运行方式

需使用 Node.js >= 24，且已在 `typescript/` 目录下完成 `npm ci`：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm run test:package
```

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [check-package.mjs](check-package.mjs) | `npm run test:package` 的执行脚本：1) `npm pack` 生成 `.tgz` 并断言归档仅包含 `package/dist/src/**`、`package.json`、`README.md`、`README.zh-CN.md`、`LICENSE`，强制检查 `dist/src/runtime/prompts/` 下全部 8 份提示词 Markdown 资产；2) 在源码树之外的临时工程 `npm install` 该 tarball；3) 执行覆盖 Layers 1–5、动态宿主表面、`modelRetry`、代理校验、多协议模型级覆写、动态输出上限、Schema v8、v2.0.0 召回限幅常量与零旧别名负向断言的 ESM 运行时消费验证；4) 执行 `tsc --noEmit --strict`（含 `@ts-expect-error` 对旧 `RecallOptions.synthesis`、`'recall'` 用途等已移除符号的负向检查与 `index.d.ts` 禁止导出校验）并直接提取已打包 `README.md` / `README.zh-CN.md` 及根仓 `README.md` / `README.zh-CN.md` 中导入 `'solaris-agent'` 的全部 TypeScript Quickstart 代码块在 `--strict` 下对已安装 tarball 编译验证 |
| [probe-scheduling-benchmark.mjs](probe-scheduling-benchmark.mjs) | 异步工具调度多拓扑模拟与真实模型对比基准脚本（含 `--self-test`、`--mode simulated` 与 `--mode live`） |
| [probe-async-scheduling.mjs](probe-async-scheduling.mjs) | 异步调度业务案例探测脚本 |
| [probe-annotation-scheduling.mjs](probe-annotation-scheduling.mjs) | 多槽工单标注异步调度对照脚本 |
| [probe-incident-scheduling.mjs](probe-incident-scheduling.mjs) | 单一告警逐步调查异步调度对照脚本 |
