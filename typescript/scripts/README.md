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
| [check-package.mjs](check-package.mjs) | `npm run test:package` 的执行脚本：1) `npm pack` 生成 `.tgz` 并断言归档仅包含 `package/dist/src/**`、`package.json`、`README.md`、`README.zh-CN.md`、`LICENSE`，强制检查 `dist/src/runtime/prompts/` 下全部 8 份提示词 Markdown 资产（`foundation/baseline.md`、`foundation/guard.md`、`scheduling/base.md`、`runtime/submit-output.md`、`runtime/delegation.md`、`runtime/task-board.md`、`compaction/selective-plan.md`、`interaction/ask-user.md`）；2) 在源码树之外的临时工程 `npm install` 该 tarball；3) 执行覆盖 Layers 1–5、动态宿主表面、`modelRetry` 步内退避重试 + `attempt_retry` 事件、`createDefaultProtocol({ proxy })` 代理构造校验、多协议 Provider 模型级覆写 + `resolveEffectiveProvider`、动态输出上限常量与解析函数、Schema v7（`SESSION_SCHEMA_VERSION === 7`）、`RUNTIME_EVENT_KINDS` 公开导出，以及 v0.20.0 Pre-1.0 冻结 API（`conversations.terminate()`/`handle.terminate()`、`409 cannot-close-root`、`COLLABORATION_TOOL_NAMES` 含 `'conversation_terminate'` 且 `isReservedToolName('conversation_close') === true`、`postToInbox`、`resume(id?)` + `resumeAll()`、`handle.submit()`、`conversations.configure()`/`handle.configure()` 结构化回执、`maxOpenChildren`、`server.profiles()` 隔离与零旧别名负向断言）的 ESM 运行时消费验证；4) 执行 `tsc --noEmit --strict`（含 `@ts-expect-error` 旧符号负向检查与 `index.d.ts` 禁止导出校验）确认公开导出与全部类型完全解析自 `node_modules/solaris-agent/dist/src/index.d.ts` |
| [probe-scheduling-benchmark.mjs](probe-scheduling-benchmark.mjs) | 异步工具调度多拓扑模拟与真实模型对比基准脚本（含 `--self-test`、`--mode simulated` 与 `--mode live`） |
| [probe-async-scheduling.mjs](probe-async-scheduling.mjs) | 异步调度业务案例探测脚本 |
| [probe-annotation-scheduling.mjs](probe-annotation-scheduling.mjs) | 多槽工单标注异步调度对照脚本 |
| [probe-incident-scheduling.mjs](probe-incident-scheduling.mjs) | 单一告警逐步调查异步调度对照脚本 |
