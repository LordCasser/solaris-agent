# Close contract gaps: session management plane, rebind and audited P0 items

## Why

rewrite-native-sdks 归档后,四模型仲裁(2026-11-10)确认三项被争议的能力全部是根合同硬缺口:会话管理面(open/metadata/list/delete,session-service「创建、打开与恢复各自明确」「Session metadata 原子创建与读取」「授权的 Session 列举」「仅删除静止 Session」四条 SHALL Requirement)、实现指纹与显式重绑定(「Session 实现依赖和显式重绑定」,boundHash/availableHash/compatible 视图 + rebind 入口)与 MCP 装配(tool-conversations「本机与 MCP 工具使用统一执行事实」「全局注册与分层工具选择」,语言 spec 自认登记)。F1–F12 交付未覆盖它们,沉默保留即违约;语言 spec 的单方面缩窄(如 TS「公开操作缩为三个,删除 list/delete」)不构成合同修订。

同时,仲裁过程暴露单项检索不可靠(方法名 grep 漏掉语义表述条款),已知 P0 候选(配置/技能、blocked 续行、输入树额度、loop 停止回执)尚需逐条坐实,且可能存在未发现的条款缺口。

## What Changes

1. **全量 spec↔实现差距审计**:对根 openspec/specs 全部 spec 的可判定 SHALL 条款逐条对照三语言公开面,产出坐实 P0 清单(含未知缺口);审计结论决定本 change 的最终范围。
2. **B 会话管理面**(已坐实):create 携带可选 metadata(原子首存、幂等返回首存、非 object → invalid-metadata/400);显式 open(只打开已存在,不存在 session-not-found/404,不新建、不调度);授权 list(只读、不触发恢复/调度/创建);静止 delete(delete 权限、204/404/session-busy 409、先移可见集合再清 Journal 与文件、中断不复活)。授权动作词汇表扩展 `{delete, configure}` 并同步根 spec 登记与三语言 README。
3. **C 实现指纹与 rebind**(已坐实):按 channel 的全局实现标识(availableHash)与 session 绑定指纹(boundHash);view 提供 `implementation:{boundHash,availableHash,compatible}`;依赖变化时保持可查询、允许通用取消、不得自动用新实现恢复;rebind 入口(configure 权限、`{expectedHead,implementationHash}`、409 冲突、串行提交边界内确认静止、首版仅 interactive 初始或已收尾 turn 边界、只影响其后新接纳输入)。
4. **A MCP 决断**:带实现成本与降级理由的完整证据交用户,二选一——补装配实现,或走正式 change 降级/移除根合同 MCP 条款(三语言验收)。本 change 不预替用户决断。
5. **审计坐实的其余 P0**:逐项列入 tasks(Python 先行→TS/Rust 镜像),或在证据充分时明确降级并走合同修订。

## 非目标

P1/P2/P3 待办(answer 自动重试、摘要续做、超限压缩、全局限流、诊断等)登记于 docs/implementation-matrix.md「已知边界与未实现」,不随本 change 实现;HTTP 交付层维持宿主职责——SDK 交付进程内方法,HTTP 表述的条款按 SDK 对应操作实现。

## 验收

每行为一任务,Python 先行定结构、TS/Rust 镜像;真实入口测试覆盖 spec 逐 Scenario;动作词表变更同步根 spec;三语言全量、交叉独立 review、源码外分发消费与独立提交为阶段门。
