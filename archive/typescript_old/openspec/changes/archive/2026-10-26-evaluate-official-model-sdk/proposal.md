# 评估以官方模型 SDK 替代手工协议实现

## Why

protocol.ts 手工维护 Chat Completions 请求和 SSE 解析。官方 SDK 可以提供 API 类型和请求封装，但是否减少本项目维护量，取决于它能否保留单次发送、完整流结束、受控 BYOK 和错误边界。

## What Changes

2026-10-26 已完成 `openai@7.43.0` 的源码检查和本地受控比较，结论是保留当前 Node fetch 与 SSE 实现。默认 typed stream 对正常结束、缺少 `[DONE]`、结束后额外数据及尾部半帧产生相同输出，无法在事件归约层恢复丢失的结束证据。`asResponse()` 能保留原始字节，但仍需现有 parser、字节上限和终态判断，当前没有抵消新增依赖的收益。

新增不进入默认包的[可复现实验](../../../../scripts/evaluate-openai-sdk.mjs)和[评估记录](../../../../docs/model-sdk-evaluation.md)。不增加模型协议或公开 API，不改变 core 的 attempt、冻结请求、期限或恢复所有权。SDK 尚未采用；“评估完成”不代表“已迁移”。

## Impact

仅 TypeScript 协议评估、手动验证入口和语言文档。`package.json`/锁文件及生产源码没有因此次评估增加依赖或改动。共同 HTTP、持久记录和三语言可观察行为保持现状。评估结论经独立交叉审查及实验重跑确认后归档；真实 provider 联调未重跑，历史 BigModel 记录仍只证明当时实现。
