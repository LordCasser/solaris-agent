# Demote HTTP delivery to reference implementation

## Why

产品定位澄清(2026-11-02):本 SDK 是内部组件,提供四类 channel 与 session 管理的**原生函数 API**;对外的 AI 服务交付(HTTP 路由、SSE、鉴权暴露)由 SDK 使用方自行包装。现状中 http adapter(共 1392 行:TS 175/Python 378/Rust 839)却持有根 spec 合同地位(session-service 17 处 HTTP/SSE 条款、9 个 spec 文件 ~34 处、8 个 HTTP 相关共同合同 runner),使"使用方自行包装"面对两套竞争性合同。

四路架构评审(arch_example)与逐目录终审确认:交付形态不属于 SDK 范畴(同 http/skill 两例同判)。用户拍板:**B1——http 模块出包,移入 examples 作为参考实现;SSE 事件语义保留为参考交付契约文档**。

## What Changes

- 三语言 http adapter 移出包分发面,进各自 `examples/`(TS `examples/http-server.ts`、Python `examples/http_server.py`、Rust `examples/http_server/{router,main}.rs`),文件头标注"参考交付层,非 SDK 合同,使用方可复制修改"。
- 公开导出面移除 http 符号(TS index、Python `__init__`、Rust lib.rs `pub use`)。
- **B02 顺修**:TS/Python 公开 `rewind()` 返回值携带 `created`(对齐 Rust 现形态);删除 TS `rewindCreated` WeakMap 旁路与 Python `_rewind` 私有调用——参考实现自此只依赖公开 API。
- Rust:axum 移 [dev-dependencies];6 个引用 `create_http_router` 的测试经 `include!("../examples/http_server/router.rs")` 共享参考实现源码;router 内部 `use crate::core::...` 改公开路径 `use solaris_agent::...`。
- Python:tests/conftest.py 将 examples/ 加入 sys.path,27 个引用文件的 import 改造;`examples/server.py` 与新参考实现的关系收敛。

## Impact

- 公开行为变化:createHttpServer/create_http_app/create_http_router 不再由包导出(0.x 阶段允许破坏性变更,无兼容层)。
- `RewindReceipt`/rewind 返回增加 `created` 字段(加法)。
- 根 spec 的 HTTP/SSE 条款**尚未迁移**:列为后续批次(见 tasks),本批只动实现与测试的归属;在条款迁移完成前,HTTP 合同 runner 的三语言一致语义由参考实现继续满足。
- 包与 schema 版本保持 0.1.0。

## 后续批次(tasks.md)

1. [x] 本批:三语言出包+移动+导出面+B02 顺修+测试引用改造。
2. [ ] 根 spec HTTP/SSE 条款迁移:9 个 spec 文件 ~34 处迁出为 `docs/design/delivery-reference.md`(逐条标注原出处),session-service 剩余条款补 API 表述;三语言 native-runtime spec 同步。
3. [ ] 共同合同 runner 处置:8 个 HTTP 相关 runner 改挂参考实现(以 examples 源码为被测物)或在条款迁移后标注为参考契约检查;实现矩阵登记口径更新。
4. [ ] 原生 API 断言补位:审查 HTTP 入口曾独证的行为(状态码映射、SSE 断连语义)中属于原生语义的部分,补 API 级断言。
5. [ ] 验收:三语言全量测试;源码外分发包消费确认 http 不在包内、examples 可用;归档。
