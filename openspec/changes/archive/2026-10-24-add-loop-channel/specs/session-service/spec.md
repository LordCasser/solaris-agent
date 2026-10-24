## ADDED Requirements

### Requirement: loop 取消覆盖未来触发

loop 的 session.abort 或 cancellations SHALL 在同一 session 提交边界持久停止未来触发并停止当前尚未结束轮，包括空闲及尚未首次提交时。已完成轮保留原结果。有限收尾后返回 `{sessionId, status: "stopped", cancelRequested: true}`，不附带业务正文；取消后不能通过 resume、输入重试或新输入重新启用该 session。

#### Scenario: 取消与定时接纳竞争
- **WHEN** 定时器准备接纳下一轮，同时收到明确取消
- **THEN** 接纳先提交则该轮进入取消收尾；停止先提交则不创建该轮；两种顺序都不再触发后续轮

#### Scenario: 单轮成功先于整体取消
- **WHEN** 本轮成功已提交但整个 loop 仍在等待，随后收到取消
- **THEN** 保留该成功结果并持久停止调度，取消回执不能仅返回原成功而遗漏停止确认

#### Scenario: 停止时原实现不可用
- **WHEN** loop 已 blocked 或服务缺少原 workflow 实现，主体仍有取消权
- **THEN** 通用取消不调用 initial、advance、模型或外部工具，也能阻止未来触发并完成必要本地收尾

### Requirement: loop 关闭保留调度

本地 session.close 或服务关闭 SHALL 停止定时唤醒、实际调用和观察并使旧调用资格失效，保留已提交调度与本轮检查点，不记为用户取消。恢复 SHALL 经过原有显式宿主入口，读取和重新认证不触发执行。

#### Scenario: 关闭与恢复授权检查竞争
- **WHEN** resume 正等待授权时宿主关闭 session
- **THEN** 该次恢复返回后不能重新启动定时器或派发，之后新的显式 resume 重新检查并按原记录恢复

#### Scenario: 已取消 loop 重启
- **WHEN** 停止事实已保存，服务在收尾期间中断并重启
- **THEN** 只继续停止收尾，不因未来 nextAt 或授权恢复启动任何新轮

### Requirement: loop 输入使用共同查询合同

loop 的首次外部输入与后续 schedule 输入 SHALL 共享 session 内 requestId 去重、JSONL commitSeq、当前读取授权、输入查询及 SSE 重连合同。列表包括定时输入，不公开 child 内部输入。调度状态、历次结果和当前轮分别投影，不新增永久等待、调度 CRUD 或另一条事件流。

#### Scenario: 重试已存在自动输入 ID
- **WHEN** 客户端对已保存的定时输入 ID 重复 POST 或重新订阅
- **THEN** 当前授权成立时返回原记录或其快照，不视为新的启动、补跑或用户输入

#### Scenario: 单轮观察断开
- **WHEN** 浏览器关闭或该输入的 SSE 断开
- **THEN** 只清理连接；loop 继续既定调度，下一次认证后通过 session/inputs 查询选择要观察的轮

## MODIFIED Requirements

### Requirement: 有限取消与关闭

服务 SHALL 持久记录有效停止决定并有限收尾，在收尾后确认业务取消；进程关闭只保留可恢复检查点，不等同于业务取消。四类 channel 的派发、结果采用与恢复统一使用[第 5.5 节的判定顺序](../../../../../../docs/design/runtime/05-conversations.md#55-停止有限收尾与恢复顺序)，已保存终态或停止决定不得被迟到结果、校验错误或恢复条件不足覆盖。

#### Scenario: 取消先于成功提交
- **WHEN** 取消已被持久接纳，模型成功结果随后返回
- **THEN** 迟到结果不能成为业务成功；服务完成有限本地收尾并保留停止原因

#### Scenario: 成功先于取消提交
- **WHEN** 结果和成功终态已提交后才收到取消
- **THEN** 服务保留原结果，不将成功改为取消

#### Scenario: 并发关闭及单个 session 清理失败
- **WHEN** 多个调用同时关闭 core，且其中一个 session 的清理失败
- **THEN** 所有关闭调用等待同一次完整清理并得到同一失败结果；其余 session 和 Journal 仍须关闭，再释放卷占用。旧句柄不能查询、重复提交、观察、恢复或取消新服务持有的工作；session.close 也丢弃已有观察尚未交付的终态缓冲

