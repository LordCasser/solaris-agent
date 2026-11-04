# 包入口:函数 API 的导出面

业务应用需要能跨版本依赖的**少量入口**;内部记录、投影和锁随原生实现演化。MCP 的公开方式(subpath/extra/feature)由各语言包决定。

SDK 是**内部组件**,以原生函数 API 交付;使用方(Python AI 服务)在进程内装配并调用,对外交付形态自行包装。本目录只做连接与导出,不持有实现。使用方视角的完整 API 地图(实现位置≠暴露位置,以下全部经包根导出):

## 装配
- `create_agent_server(options) -> AgentServer` —— 进程内运行时入口(卷锁/许可/目录生命周期);实现 server/
- `AgentServer`:create_session/open_session/list_sessions/delete_session/recover/close

## 定义(宿主声明,实现 definitions/)
- `define_generation_channel` / `define_workflow_channel` / `define_interactive_channel` / `define_loop_channel`(含 initial/advance/readOutput 等宿主回调合同)
- `define_tool`(schema、execute、toModel、重放声明)
- provider/模型目录声明、MCP 声明(可选)

## 会话句柄(实现 session/ 与 core/)
- `Session`:submit/cancel/configure/rebind/rewind/resume/close;读取 view/messages/response/context/activity/toolFacts/readToolValue/usage;观察 watch(AsyncGenerator)
- `Submission`:wait
- **`WorkflowContext`**(实现于 core/execution/workflow/,公开合同类型):宿主 advance 回调收到的上下文——investigate/request/save/toolFacts/finish

## 错误(实现 errors/)
- `ServiceError`/`ModelError`(稳定 code;同错误经调用返回、持久输入查询与观察流一致解释)

不导出:records/storage/context 内部结构、surface 投影函数、util 叶子。内部状态、日志与投影不是公共 API(AGENTS.md);包消费验证须在源码目录外使用实际分发产物。

## 边界示例

应用更新包版本后,应能继续从公开入口装配服务。验证应从实际分发物(wheel/tgz/crate)创建并重开一个 session,而非 import 源码目录中的 Journal。

[所属模块](README.md) · [相关现行合同](../openspec/specs/multilanguage-sdk/spec.md)
