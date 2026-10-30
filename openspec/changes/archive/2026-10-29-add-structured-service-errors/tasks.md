# Tasks

## TypeScript

- [x] 在原错误类型和投影上实现可选 details，并贯通 SDK、HTTP、SSE `result.error` 与历史读取；设计记录见 [TypeScript 文档](../../../../typescript/docs/README.md)。
- [x] 验证接纳前拒绝与接纳后失败、缺省 details、HTTP/SSE/历史一致性、权限隔离和错误不泄露正文或秘密；故障后查询与恢复保持原结果。
- [x] 运行相关回归、类型检查，并从源码目录外消费实际 npm 分发产物。

## Python

- [x] 在原服务异常和错误投影上实现可选 details，贯通 SDK、HTTP、SSE 与历史读取；设计记录见 [Python 文档](../../../../python/docs/README.md)。
- [x] 验证接纳前拒绝与接纳后失败、缺省 details、跨传输一致性、权限隔离，以及取消/恢复不会丢失或替换错误结果。
- [x] 运行相关回归，并从源码目录外消费实际 sdist→wheel 分发产物。

## Rust

- [x] 在原服务错误和公开投影上实现可选 details，贯通 SDK、HTTP、SSE 与历史读取；设计记录见 [Rust 文档](../../../../rust/docs/README.md)。
- [x] 验证接纳前拒绝与接纳后失败、缺省 details、跨传输一致性、权限隔离、写入失败和恢复后的错误事实。
- [x] 运行相关回归，并从源码目录外消费实际 crate 分发产物。

## Acceptance

- [x] 三语言对照相同错误 fixture，确认 code/message/details 的可观察合同一致且敏感值不泄漏。
- [x] 对抗验证错误写入失败、客户端断连/取消、重新查询与恢复；分别记录受控测试与真实联调范围。
- [x] 三语言实现、语言设计和源码外消费全部验收后，才合并根合同、更新实现矩阵及版本映射并归档；文档校验不等于实现验收。

验收（2026-10-29）：TS 330 项、Python 429 项、Rust 默认/MCP 原生全套通过；三语言实际 tarball、默认/MCP wheel、crate 均完成源码外消费。72 组共同 workflow/delegation/configuration/usage/HTTP/Journal/timeline 对照通过，委派 audit 另断言同一 material-read 来源工具与标识形状。根和三个语言层 strict 全通过。

对抗验证涵盖同一停态双方同时篡改 details、删除或后补详情、非法 JSON 类型、闭合工具事实、错误持久化失败、取消和迟到失败竞争。保留原 target enum 参数 schema；没有为诊断放宽授权或校验。范围为受控 provider、本地 MCP 与进程恢复，未新增真实 IAM/provider 联调。
