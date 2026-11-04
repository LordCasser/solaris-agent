# Tasks

## 批次 1:出包与移动(执行中,2026-11-02)

- [x] TypeScript:done(receipt.created + journal 只存 5 字段持久回执;11 处引用改道;pack 48 files 无 http;tsc 0 错;--experimental-sqlite 388 tests 中 http/rewind 全过)
- [x] Python:done(rewind 返回附加 created,HTTP 体不含;16 文件改造;pytest 488/0;wheel 无 http;timeline/model-usage 共同合同 runner 复验过)
- [x] Rust:done(router/main 拆分,use 全改 solaris_agent 公开路径;axum→dev-deps;6 测试 include! + 计划外 2 个 examples 引用处理;cargo test 227/0、mcp 232/0 在停止测试指令前完成)
- [x] 验证:三语言基线逐条一致(全部在用户停止测试指令之前执行;import 已出包符号确认失败)。
- 备注:TS coder 标记根 spec timeline-branches:213 rewind 响应条款滞后(批次 2 一并处理);Rust 标记 scripts/check-http-contract.py:124 旧路径失效(批次 3);rust/target 因后续大改保留缓存未清理;check-package.py(Rust 侧)已改未跑。

## 批次 2:根 spec 条款迁移

- [ ] HTTP/SSE 条款出 9 个 spec(~34 处)→ docs/design/delivery-reference.md(标注原出处与非验收门地位)
- [ ] session-service 等剩余条款补原生 API 表述(观察=watch API)
- [ ] 三语言 native-runtime spec 同步

## 批次 3:合同 runner 与断言

- [ ] 8 个 HTTP 相关 runner 改挂参考实现或标注参考契约
- [ ] 原生语义断言补位(状态码映射/SSE 断连语义中原生部分)
- [ ] 实现矩阵登记口径更新

## 批次 4:验收与归档

- [ ] 三语言全量绿;分发包外消费验证(包内无 http、examples 可编译运行)
- [ ] docs(02-api.md、各语言 architecture/development)同步
- [ ] 归档登记
