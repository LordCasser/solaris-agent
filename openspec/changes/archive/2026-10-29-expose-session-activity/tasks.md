# Tasks

## TypeScript

- [x] 从 Journal 派生活动 snapshot、增量、session/conversation scope 与稳定进度读取；实现设计见 [TypeScript 文档](../../../../typescript/docs/README.md)。
- [x] 验证 direct request 无 conversation、主子关系不含 role、tool status 含 not-executed/unknown、完成后的 `find_input(request_id).progress`。
- [x] 验证工具参数/结果摘要不泄露 value，须经 `read_tool_value` 当前授权读取；取消、拒绝和恢复的活动增量与冷重建一致。
- [x] 运行相关回归，并从源码目录外消费实际 npm 分发产物。

## Python

- [x] 从 Journal 记录实现 session/conversation 活动快照与增量，并公开稳定 input progress 路径；实现设计见 [Python 文档](../../../../python/docs/README.md)。
- [x] 验证无 conversation 的直接请求、role 不出现在公开活动、工具未执行/结果未知和最终进度查询。
- [x] 对抗验证 scope 缩小不绕过读取权限、受控 tool value 读取、SSE 断连/重连、取消、恢复与重启后的派生结果一致。
- [x] 运行相关回归，并从源码目录外消费实际 sdist→wheel 分发产物。

## Rust

- [x] 从原 Journal 派生活动 snapshot/delta，支持 session/conversation 观察和稳定 input progress 读取；实现设计见 [Rust 文档](../../../../rust/docs/README.md)。
- [x] 验证 direct request 表达、role 缺席、tool not-executed/unknown 及完成后的持久 progress 查询。
- [x] 对抗验证观察权限失效、取消/恢复竞争、tool value 只由受控读取接口交付、增量游标与重放一致。
- [x] 运行相关回归，并从源码目录外消费实际 crate 分发产物；验证结束清理本项目 `target/`。

## Acceptance

- [x] 三语言共同 fixture 对照 snapshot 与事件增量、scope、无 conversation 表达、工具状态和 progress；确认都能从同一批 Journal 重建。
- [x] 覆盖授权拒绝、SSE 断连/重连、取消、恢复、未知外部结果和 interactive 工具值读取；分别记录受控与真实联调证据。
- [x] 完成三语言源码外分发消费后再合并合同、更新实现矩阵并归档。

验收（2026-10-29）：TypeScript 347 项、Python 449 项、Rust 默认/MCP 全套及源码外 tarball/wheel/crate 默认和 MCP 消费通过。新增 scripts/check-activity-contract.py 的 8 项共同结果三语言一致；旧 89 组复验通过，共 97 组。共享检查包含 session/conversation scope、工具增量去重、原 rawArguments SHA-256、首次 startedAt/endedAt、断连重连不取消、direct request 无假 conversation、最终 progress 与 SIGKILL 冷重建。

原生另验证真实 delegation 父子、工具/模型 unknown 与当前调用所有权、workflow 根调查、loop 当前/最近轮、旧 turn/binding 工具值、读取撤权、失败工具及首派发时间不可覆盖。TypeScript 用 70 个真实完成调用验证正常长历史重连，初始工具状态不占实时队列；比较排除事件 commitSeq，不重播未变化工具。SSE 测试观察器改为先 shutdown socket、等待读取线程退出再关闭 response，消除测试 harness 的并发双关闭；异常仍传回主测试失败，不吞掉异常。

全部为本机受控 provider、进程和协议验证，不包含生产 BYOK/IAM 或主机断电。活动不新建持久账本；分支与轮次范围沿原记录，时间未知为 null。完成后清理本项目 Rust target。
