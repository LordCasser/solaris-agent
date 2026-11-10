# Tasks

按 proposal 顺序推进;审计先行坐实范围,已坐实的 B/C 与审计并行。每任务 Python 先行,TS/Rust 镜像;一个任务=一个语言一个行为。

## 审计

- [ ] 全量 spec↔实现差距审计:根 specs 全部可判定 SHALL 条款逐条对照三语言公开面,产出坐实 P0 清单(含条款引用与三语言现状行号);已知候选(配置/技能、blocked 续行、输入树额度、loop 停止回执)逐条判定,发现未知缺口一并列入。

## B 会话管理面(已坐实:session-service 四条 Requirement)

- [ ] Python:create+metadata(原子首存/幂等首存/invalid-metadata)、open(404 不新建)、list(授权只读)、delete(delete 权限/静止判据/204/404/409/先移集合再清文件/中断不复活);动作词表扩 `{delete, configure}`;真实入口测试覆盖逐 Scenario。
- [ ] TypeScript 镜像 B。
- [ ] Rust 镜像 B。
- [ ] 根 spec 动作词表段更新 `{create,submit,read,execute,cancel,rewind,delete,configure}` + 三语言 README 同步。

## C 实现指纹与 rebind(已坐实:session-service「Session 实现依赖和显式重绑定」)

- [ ] Python:per-channel 实现标识(availableHash)与 session boundHash、view `implementation:{boundHash,availableHash,compatible}`、依赖变化不自动新实现恢复、rebind 入口(configure 权限/expectedHead+implementationHash/409/串行边界静止确认/首版仅 interactive/只影响后续输入);逐 Scenario 测试。
- [ ] TypeScript 镜像 C。
- [ ] Rust 镜像 C。

## A MCP 决断(合同决断项,不预判)

- [ ] 实现成本 vs 降级理由的完整证据包(条款原文、语言 spec 自认、装配工程量草图、替代模式),交用户二选一。
- [ ] (按决断)MCP 装配实现三语言,或正式合同降级 change(修订 tool-conversations 两条 Requirement+三语言验收)。

## 审计坐实的其余 P0

- [ ] (按审计结果逐项登记;每项 Python 先行→镜像,或证据充分时降级)

## 门禁

- [ ] 三语言全量、交叉独立 review×3(对照 spec 逐 Scenario)、源码外分发消费(管理面+rebind 面真实入口)、文档同步、独立提交。
