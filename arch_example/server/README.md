# Server:进程内运行时(非网络服务)

# Server 进程边界

## 职责

- `server/` 装配部署资源并管理跨 session 生命周期。
- 它读取 channel/provider/tool 定义和宿主授权、凭证回调，创建或打开存储句柄并返回公开 `AgentServer`。
- 每个 session 的记录状态由 session 句柄及 storage 管理。
- server 持有 registry、服务级模型/工具许可和数据卷生命周期，不持有另一份 session 状态副本。

## 生命周期路径

- 创建路径先验证部署定义和 implementation identity，再按 channel/session 身份串行初始化。
- open 只加载已有对象。
- list 和 delete 都检查当前主体权限。
- 恢复扫描固定原对象并显式恢复。
- close 等待工作及 I/O 收尾后释放卷所有权。
- server 不替代 session 的输入提交边界，也不因 HTTP 断连关闭活动 session。

## 文件

- [`__init__.py`](__init__.py) · [文件设计](__init__.md)　目标装配入口，组合 options、registry、storage 和 channel，再导出 `AgentServer`。
- [`options.py`](options.py) · [文件设计](options.md)　描述 data directory、channel/provider/tool 注册、授权/凭证解析及容量限制。
- [`agent_server.py`](agent_server.py) · [文件设计](agent_server.md)　公开服务级 create/open/list/delete/recover/close 调用面。
- [`session_registry.py`](session_registry.py) · [文件设计](session_registry.md)　按 channel 与 sessionId 合并并发加载，串行化相同对象的创建、删除和失效。
- [`capacity.py`](capacity.py) · [文件设计](capacity.md)　持有服务级模型与工具并发许可。
- [`create_session.py`](create_session.py) · [文件设计](create_session.md)　授权初始化并提交初始 metadata/configuration。
- [`open_session.py`](open_session.py) · [文件设计](open_session.md)　读取已存在 session 并验证主体/基础访问权，输出受授权的 Session 句柄。
- [`list_sessions.py`](list_sessions.py) · [文件设计](list_sessions.md)　按当前主体和指定 channel 分页枚举可见 session metadata。
- [`recovery_scan.py`](recovery_scan.py) · [文件设计](recovery_scan.md)　扫描已持久 session 并对每个固定对象显式发起恢复。
- [`implementation_hash.py`](implementation_hash.py) · [文件设计](implementation_hash.md)　为被 session 引用的实现生成/选取内容身份。

## 合同与实现对照

- 共同约束见 [session-service](../../openspec/specs/session-service/spec.md)、[session-configuration](../../openspec/specs/session-configuration/spec.md)、[model-catalog](../../openspec/specs/model-catalog/spec.md) 和 [multilanguage-sdk](../../openspec/specs/multilanguage-sdk/spec.md)。
- 当前实现边界可对照 [TypeScript](../../typescript/src/core.ts)、[Python server](../../python/src/solaris_agent/core/_server.py)、[Rust server](../../rust/src/core/server.rs) 及各语言[架构文档](../../typescript/docs/architecture.md)。
- 本目录是职责示意，不是新增的公开模块 API。

## 可核验的服务竞争

- 两个并发 create 使用同一 `{channel,sessionId}` 时只能初始化一个持久对象，响应丢失后的重试要取回原对象。
- delete 与活动输入/loop 接纳竞争时，若 session 非静止必须拒绝删除，旧句柄不能在删除后重新指向同 ID 新对象。
- 实现需用同身份并发屏障检查 registry/生命周期锁，而非只验证单次调用。
- 对应 [session-service](../../openspec/specs/session-service/spec.md) 的持久接纳、创建/打开、静止删除和恢复扫描。
- 测试导航：[TypeScript storage ownership](../../typescript/test/storage-ownership.test.ts)、[Python storage ownership](../../python/tests/test_storage_ownership.py)、[Rust storage ownership](../../rust/tests/storage_ownership.rs)。

[上一级模块](../README.md) · [完整文件索引](../DIRECTORY.md)
