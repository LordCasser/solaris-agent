## 1. Independent debt

- [x] 1.1 将 D-J01 从 timeline 分支交付中独立拆出，记录范围及共同等价性边界。
- [x] 1.2 测量三语言候选构造、校验、版本索引及冷重建成本；分别给出必要改动。

## 2. TypeScript

- [x] 2.1 补充原生设计和增量 spec，实施经测量证明必要的 Journal 改动。
- [x] 2.2 验证 Promise 提交竞争、半行、完整行丢回执、旧快照和损坏中间记录，与完整校验对照。

## 3. Python

- [x] 3.1 补充原生设计和增量 spec，实施经测量证明必要的候选/校验改动。
- [x] 3.2 验证线程追加中的 CancelledError、close、原子发布与冷重建，与完整校验对照。

## 4. Rust

- [x] 4.1 补充原生设计和增量 spec，实施经测量证明必要的共享记录/校验改动。
- [x] 4.2 验证阻塞写入持锁、future 丢弃、Arc 旧快照和文件故障；完成后清理本项目 target。

## 5. Acceptance

- [x] 5.1 三语言比较共同合法/损坏批次与恢复场景，保留访问/分配及运行时间的独立证据。
- [x] 5.2 相关回归、实际包消费和对抗审查完成后再归档；不借 timeline 的验收代替本 change 的证据。

三语言原生实现、独立对抗审查、共同合同与实际包消费已完成并统一归档。


## 2026-10-27 验收证据

| 实现 | 原生与实际包消费 | 原生算法、访问/分配与失败证据 |
|---|---|---|
| TypeScript | 249/249、类型检查；源码外 tarball 1/1 | [设计与测量](../../../../typescript/docs/journal-candidate-validation.md)、[原生 change](../../../../typescript/openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/tasks.md) |
| Python | 229 项；实际 sdist→wheel 默认/MCP 消费通过 | [设计与测量](../../../../python/docs/journal-candidate-validation.md)、[原生 change](../../../../python/openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/tasks.md) |
| Rust | 默认 122/MCP 127，examples/fmt；crate 消费 3/4 | [设计与测量](../../../../rust/docs/journal-candidate-validation.md)、[原生 change](../../../../rust/openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/tasks.md) |

共同 HTTP 13、workflow 15、timeline 4、Journal 6 组通过。三语言同轮对照后，TypeScript 最后修复校验计划生命周期，再独立复跑全部四个共同脚本；其余两语言和脚本未改变。Journal 验证损坏中间行不能被尾部恢复掩盖、冻结 payload、伪造安全点类型、错误 rewind 来源、缺失原文及半行恢复。没有新增真实 provider/IAM/业务 MCP 或主机断电验收。

对抗审查修复 Python 缺失键/turn 引用与 falsey terminal 发布异常，TypeScript 分组墓碑、反向失效边积累及旧 head 保留校验计划。旧完整 validator、独立物化/文件 oracle、原有授权/停止/取消与工具配对仍保留；完整 cold 成本和 Rust 主表首写 O(N) 明确记录。Python 既有同值旧 node 重绑定问题另立 [D-J02](../../../../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md)，仅登记未实施。

四个最终分发包的 81 个运行时/构建文件与最终源码逐字节一致。整体、三语言包及七项 schema 保持 0.1.0；未发布。验证后 cargo clean 释放本项目 4.7 GiB，保留锁文件、分发包与全局缓存。
