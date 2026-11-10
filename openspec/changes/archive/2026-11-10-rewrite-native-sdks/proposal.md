# Rewrite native SDKs from the core outward

## Why

三语言原实现经四轮审查确认结构性债务集中(core god-module、归属重复、命名漂移),且 2026-11-02 会话内完成重定位:SDK 是**内部组件**,提供 channel/session 管理的原生函数 API;交付层(HTTP/SSE)已出包进 examples(demote-http-delivery)。与其继续修补,不如按已定稿的目标树(arch_example,四路对抗评审+两轮口径裁决后的讨论树)从核心重新生长。

指导定律(Gall):能运行的复杂系统从能运行的简单系统演化而来。每个特性=一个可运行增量;一个模块的完成允许跨多轮特性渐进迭代。

## What Changes

- 旧实现整体存档:`archive/python_old/`、`archive/rust_old/`、`archive/typescript_old/`(只读参考,可搬已验证部件如 llm wire 实现、errors;不重写运行过的代码)。
- 新空骨架已建(十目录:server/session/records/core/storage/definitions/llm/errors/util;实现树无 http/skill/proposals)。
- 逐特性实现,Python 先行验证结构,TS/Rust 随后同队列同步(最终满足"新行为三语言同步落地")。

## 特性队列(Gall 序)

| # | 特性 | 可运行增量 |
|---|---|---|
| F1 | generation 最小闭环 | create→submit→围栏组装→单次模型调用→JSONL 持久化→wait 终态 |
| F2 | 持久化与恢复 | 批次原子、requestId/sessionId 幂等持久化、重启 recover、卷锁 |
| F3 | 错误与停止 | 错误体系、cancel、停止优先、期限 |
| F4 | interactive | 主 conversation/turn、followUp 队列、messages surface |
| F5 | 工具 | definition/registry/证据/回执配对/batch(end 独占)/read_artifact |
| F6 | workflow | checkpoint/investigate/WorkflowContext/end 候选 |
| F7 | 委派 | child/observe(wait)/ask/send/等待环检测 |
| F8 | loop | 调度/轮锚点/严格晚于收尾的下一时点 |
| F9 | timeline | 分支/rewind/continuation/safe point |
| F10 | 压缩 | 预算/摘要/采用(§8.5 五约束) |
| F11 | surface 观察 | watch/activity/facts/usage |
| F12 | 权限完整化 | authorize 全动作面/来源/恢复三分流 |

## 模块演进矩阵(任务书"允许修改范围"依据)

回改而非重写;未列模块当轮只读。

| 模块 | F1 形态 | 回改特性 |
|---|---|---|
| storage | 最简 JSONL | F2 原子+重放;F9 索引;F10 压缩记录 |
| session | create/submit/wait 直通 | F2 幂等+recover;F3 cancel;F4 turn/队列;F9 rewind |
| core/model | 单 attempt | F2 重试;F3 期限;F10 触发 |
| definitions | generation 工厂 | F4/F6/F8 各回加一种 |
| core/context | guard+content | F4 前缀;F5 工具段;F10 摘要替换 |
| surface | wait+view 最小 | F4 messages;F11 全量观察 |
| server | 无锁单进程 | F2 卷锁+冷加载;F11 观察注册 |
| tool/conversation/execution | 空(F1 仅 execution/generation) | F4-F8 各自首建 |

## 纪律

- 每 subagent 一个特性;KISS 铁律(最直观实现、少用高阶语言特性、函数<50 行/模块<400 行、一行一句、嵌套≤3)
- 每轮完成判据:测试绿 + 受影响模块 README 按文件同步(AGENTS.md 文档分层)+ 语言 README 状态行
- 合同锚:各特性对应根 spec;公开行为与根 spec 冲突时停下上报,不得擅改合同
- 版本 0.1.0 不变;三语言全量齐备前不宣称跨语言完成

## Status

- 骨架:三语言完成(2026-11-02),`*_old` 存档在位(2026-11-10 起收敛于 `archive/`)
- F1:Python 执行中
