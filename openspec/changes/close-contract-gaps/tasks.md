# Tasks

按 proposal 顺序推进;审计先行坐实范围,已坐实的 B/C 与审计并行。每任务 Python 先行,TS/Rust 镜像;一个任务=一个语言一个行为。

## 审计

- [x] 全量 spec↔实现差距审计(sol,2026-11-10):根 12 spec/142 Requirement 逐条对照,**坐实 17 族 P0**。四候选全部坐实(配置技能 GET/PUT+skills+受限默认选择、blocked 续行被排除在恢复外、输入树额度须含全部后代而现仅原身份累计、loop 首次前停止+专用回执);旧待办重判 2 族升 P0(endpoint/child 压缩与摘要续做系 tool-conversations 条款、停止说明进上下文系 interactive 条款);**新发现 8 族**(工具声明上限/继承、执行上下文缺配置/代数/父身份、安全点缺 branchId/commitSeq 与 Rust rewind 声明、停止回执带 details、生成登记后重授权、多语言装配浅引用、loop 有限轮预算、委派族四项);排除误报 1(S7 原身份恢复累计已满足其条款)。新发现 8 族的条款引用来自审计,实现任务派发时逐项先验原文。

## 坐实的其余 P0(按审计,逐项先验条款后实现;Python 先行→镜像)

- [ ] 配置/技能运行时选择(session-configuration GET/PUT+skills 快照+受限默认选择)
- [ ] blocked 检查点显式续行(授权恢复后续行 blocked 输入)
- [ ] 输入树共享额度(额度含全部后代)
- [ ] loop 首次接纳前停止+会话级停止回执
- [ ] endpoint 超限自动压缩与 child 触发压缩、中断摘要恢复续做(重判升 P0)
- [ ] 后续轮次停止说明投影进上下文(重判升 P0)
- [ ] 新发现 8 族:工具上限/继承、执行上下文字段、安全点字段+Rust rewind 声明、停止回执 details、生成重授权、装配浅引用、loop 轮预算、委派四项——逐项先验后 Python 先行

## B 会话管理面(已坐实:session-service 四条 Requirement)

- [x] Python:create+metadata(原子首存/幂等首存/invalid-metadata)、open(404 不新建)、list(授权只读)、delete(delete 权限/静止判据/204/404/409/先移集合再清文件/中断不复活);动作词表扩 `{delete, configure}`;真实入口测试覆盖逐 Scenario。
- [x] TypeScript 镜像 B。
- [x] Rust 镜像 B。
- [x] 根 spec 动作词表段更新 `{create,submit,read,execute,cancel,rewind,delete,configure}` + 三语言 README 同步。

## C 实现指纹与 rebind(已坐实:session-service「Session 实现依赖和显式重绑定」)

- [x] Python:per-channel 实现标识(availableHash)与 session boundHash、view `implementation:{boundHash,availableHash,compatible}`、依赖变化不自动新实现恢复、rebind 入口(configure 权限/expectedHead+implementationHash/409/串行边界静止确认/首版仅 interactive/只影响后续输入);逐 Scenario 测试。
- [x] TypeScript 镜像 C。
- [x] Rust 镜像 C。

## A MCP 决断(合同决断项,不预判)

- [ ] 实现成本 vs 降级理由的完整证据包(条款原文、语言 spec 自认、装配工程量草图、替代模式),交用户二选一。
- [ ] (按决断)MCP 装配实现三语言,或正式合同降级 change(修订 tool-conversations 两条 Requirement+三语言验收)。

## 审计坐实的其余 P0

- [ ] (按审计结果逐项登记;每项 Python 先行→镜像,或证据充分时降级)

## 门禁

- [ ] 三语言全量、交叉独立 review×3(对照 spec 逐 Scenario)、源码外分发消费(管理面+rebind 面真实入口)、文档同步、独立提交。
