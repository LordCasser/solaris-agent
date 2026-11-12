# Tasks

## 批次 1:出包与移动(执行中,2026-11-02)

- [x] TypeScript:done(receipt.created + journal 只存 5 字段持久回执;11 处引用改道;pack 48 files 无 http;tsc 0 错;--experimental-sqlite 388 tests 中 http/rewind 全过)
- [x] Python:done(rewind 返回附加 created,HTTP 体不含;16 文件改造;pytest 488/0;wheel 无 http;timeline/model-usage 共同合同 runner 复验过)
- [x] Rust:done(router/main 拆分,use 全改 solaris_agent 公开路径;axum→dev-deps;6 测试 include! + 计划外 2 个 examples 引用处理;cargo test 227/0、mcp 232/0 在停止测试指令前完成)
- [x] 验证:三语言基线逐条一致(全部在用户停止测试指令之前执行;import 已出包符号确认失败)。
- 备注:TS coder 标记根 spec timeline-branches:213 rewind 响应条款滞后(批次 2 一并处理);Rust 标记 scripts/check-http-contract.py:124 旧路径失效(批次 3);rust/target 因后续大改保留缓存未清理;check-package.py(Rust 侧)已改未跑。

## 批次 2:根 spec 条款迁移

- [x] spec 条款迁出:37 处 HTTP/SSE 已逐条处理(9 个 spec:session-service 17、interactive-channel 4、multilanguage-sdk 4、usage-statistics 3、tool-conversations 3、timeline-branches 3、loop-channel 1、generation-channel 1、workflow-channel 1);路径、状态码与 SSE 事件迁入 [参考交付层](../../../docs/design/delivery-reference.md),标注原出处与"不构成 SDK 验收门"。复核:`grep "HTTP\|SSE" openspec/specs/*/spec.md` 零命中,12 个 spec 计数全 0,Requirement/Scenario 数与改前一致。
- [x] 剩余条款改原生表述:整句删除 6 条(rebind、activity+events、responses、delete、context、usage 预检查),其余改为观察流/观察事件/观察入口/读取/`result.error`/传输成功。语义保留:delete 仍要求 SDK 提供对应操作并检查当前 delete 权限、忙碌时 `session-busy` 拒绝且不隐式取消;rebind 仍要求当前 configure 权限与冲突拒绝;活动与输入观察仍只读、不启动或恢复工作。
- [x] 三语言 native-runtime spec 同步:三份头部"公开 HTTP 资源与字段"→"公开 API 字段";TS"HTTP 成功"→"传输成功"、观察增量的来源注记改为 HTTP/SSE 交付归使用方;Python/Rust"活动或 SSE"→"活动或观察流"。模型协议 SSE 帧、历史来源注记与"交付归使用方"表述按原样保留。
- 备注:参考实现一栏(delivery-reference 映射表逐行指向各语言 `examples/` 参考实现的具体代码位置)仍未做,由后续任务补。根 spec 仍有无 HTTP/SSE 字样的传输残留,不在本批 37 条内,建议作为后续单项:timeline-branches 入口表其余行(`GET /safe-points`、`POST /rewinds`、`POST /inputs`、`POST /cancellations`、`GET session`、`GET /messages`)及其 400/404/409 状态码;session-service 的 `/404`、`409`、`503`;session-configuration 的 `GET`/`PUT /channels/:channel/sessions/:sessionId/configuration` 与 `PUT 返回 403`;usage-statistics 的 `GET /channels/{channel}/sessions/{sessionId}/usage`。

## 批次 3:合同 runner 与断言

- [ ] 8 个 HTTP 相关 runner 改挂参考实现或标注参考契约
- [ ] 原生语义断言补位(状态码映射/SSE 断连语义中原生部分)
- [ ] 实现矩阵登记口径更新

## 批次 4:验收与归档

- [ ] 三语言全量绿;分发包外消费验证(包内无 http、examples 可编译运行)
- [ ] docs(02-api.md、各语言 architecture/development)同步
- [ ] 归档登记
