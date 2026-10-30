# Tasks

## TypeScript

- [x] 实现 create/open 的存在性区分、显式 recover，以及空闲条件下的 rebind；实现设计见 [TypeScript 文档](../../../../typescript/docs/README.md)。
- [x] 验证初始化提交后响应丢失、同 ID 幂等、不存在 open 不建文件、删卷后不静默重建；hash 仅因 channel 实际依赖变化而变化。
- [x] 验证在途/队列/辅助提交/活动 loop 阻止 rebind，旧历史与冻结 request 不变，rebind 只影响未来输入；取消、失败和进程恢复均不重做旧工作。
- [x] 运行相关回归，并从源码目录外消费实际 npm 分发产物。

## Python

- [x] 实现 create/open/recover/rebind 边界，且 rebind 不作为隐式 `recover`；实现设计见 [Python 文档](../../../../python/docs/README.md)。
- [x] 验证首创与原 ID 重试、Journal 缺失、实现 hash channel 依赖范围、显式取消/恢复及未完成 workflow 不迁移。
- [x] 对抗验证 rebind 与并发提交、取消、关闭及 loop 触发的竞争；旧 request/input/history 不被重新绑定，只影响之后新接纳输入。
- [x] 运行相关回归，并从源码目录外消费实际 sdist→wheel 分发产物。

## Rust

- [x] 实现 create/open/recover/rebind 语义与 session/channel 实现身份；实现设计见 [Rust 文档](../../../../rust/docs/README.md)。
- [x] 验证同 ID 幂等、缺失不重建、依赖哈希最小范围、活动工作的拒绝边界及不可变旧历史。
- [x] 对抗验证串行提交与 rebind、loop/父回调活动、取消优先级、写入失败和进程恢复；未完成 workflow 不迁移。
- [x] 运行相关回归，并从源码目录外消费实际 crate 分发产物；完成后清理本项目 `target/`。

## Acceptance

- [x] 三语言共同对照 create/open/recover/rebind 状态码/结果、缺失 Journal、hash 边界及未来输入生效点。
- [x] 确认无 rebind 能改变旧历史/冻结请求或启动未完成 workflow；分别记录受控测试与真实联调证据。
- [x] 全部语言完成实现、失败/恢复验证、公开包消费后才更新根合同及实现矩阵并归档。

验收（2026-10-29）：TypeScript 339 项、Python 441 项、Rust 默认/MCP 全套及三语言源码外分发消费通过。新增 check-rebind-contract.py 的 10 项 HTTP 结果三语言一致；原有 72 组及 storage-owner 7 项复验通过，共 89 组。输入授权跨 rebind、新模型读取旧工具来源、移除旧工具后冷读、close/auth 竞争分别由原生受控测试验证。旧 request/result/usage 与原消息身份保持，重绑不采样，rewind 恢复截点绑定。Journal 的写入不明和修尾沿现有原子批次合同及 8 项共同恢复/损坏检查验收。

验证边界：全部模型服务为本机受控 provider/协议，没有生产 BYOK、IAM 或主机断电验证。provider 定义可用性继续沿现有冻结目录比较；本项不重构 provider 目录。TypeScript 全量曾暴露测试 setup 覆盖传入 hash map 和新增原 input turn 索引依赖，已修正 fixture，并将常数访问断言精确更新为 4；最终全量通过，没有提高业务期限或加重试。所有版本仍为首发 0.1.0。
