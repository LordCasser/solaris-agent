# 多语言 SDK monorepo

## Why
主分支定位为供开发者二次开发的云端 agent SDK。当前只有 TypeScript 实现，需要清晰的语言目录与同一份行为合同。前置基线为审查完成的 `9253eaf`；本次补齐既有 change，不扩展 PRD 的未来能力。

## What Changes
- 一级目录按 TypeScript、Rust、Python 分开，共享根目录规格与文档。
- Rust、Python 原生实现既有 session、四类 channel、工具/MCP、HTTP 与阻塞压缩合同。
- 后续 change 同步三种语言的实现和对抗性验收。

## Capabilities
### New Capabilities
- `multilanguage-sdk`: 仓库语言边界、共享规格与逐语言验收要求。

### Modified Capabilities
无运行时行为变更；新增语言遵循既有六项共享 spec。

## Impact
TypeScript 构建与部署工作目录迁入 `typescript/`，不保留根目录兼容入口。新增独立 Cargo crate 与 Python package。宿主指定持久数据卷；不承诺跨语言互开已有 JSONL 卷，公开 HTTP 与行为合同保持一致。
