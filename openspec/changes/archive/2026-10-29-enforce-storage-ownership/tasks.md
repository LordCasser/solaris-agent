# Tasks

## TypeScript

- [x] 实现数据卷生命周期 OS 级独占锁，并在 Journal 打开、写入或修尾前取得；实现设计见 [TypeScript 文档](../../../../typescript/docs/README.md)。
- [x] 验证同路径及路径别名的双进程竞争、第二进程明确失败且不改数据、正常关闭释放、初始化中途失败释放及重启恢复。
- [x] 运行相关回归，并从源码目录外消费实际 npm 分发产物。

## Python

- [x] 实现数据卷生命周期 OS 级独占锁；不能以进程内 `_volumes` 集合替代；设计见 [Python 文档](../../../../python/docs/README.md)。
- [x] 验证双进程竞争、失败进程不创建/修复 Journal、关闭和异常退出释放、恢复后独占重新建立。
- [x] 运行相关回归，并从源码目录外消费实际 sdist→wheel 分发产物。

## Rust

- [x] 实现数据卷生命周期 OS 级独占锁，并与服务/Journals 所有权对齐；设计见 [Rust 文档](../../../../rust/docs/README.md)。
- [x] 验证双进程竞争、第二进程不取得可写 handle、不改变文件、drop/关闭释放及故障启动回收。
- [x] 运行相关回归，并从源码目录外消费实际 crate 分发产物；Rust 验证结束清理本项目 `target/`，保留锁文件。

## Acceptance

- [x] 三语言在同一主机对照：同卷仅一个可写 owner，独立卷可并行；竞争拒绝结果明确且一致。
- [x] 对抗检查首次启动、恢复修尾、写入中断、关闭竞争和 owner 进程终止；将 OS 进程锁与不支持的分布式锁语义区分记录。
- [x] 分别记录受控双进程测试与真实部署联调；完成源码外分发消费后才可合并、更新实现矩阵并归档。

验收（2026-10-29）：TS 333 项、Python 431 项、Rust 默认/MCP 全套，以及三语言源码外分发消费通过。新增 scripts/check-storage-ownership-contract.py 的 7 项真实进程结果三语言一致：冲突、别名、失败不写 Journal、独立卷、终止释放、历史不重采样、SIGKILL 后显式恢复。相关 HTTP 15、Journal 8、configuration 3、delegation 4、timeline 4 组均三语言通过。根及三语言 strict、Rust fmt、diff check 通过。

受控错误覆盖初始化中途失败、Journal 关闭失败仍释放、SQLite 损坏不误报占用，以及代码/路径不泄漏。TypeScript CLI 仅额外公开已知 ServiceError.code，保留未知启动错误的固定安全消息。Python Windows msvcrt 分支未在 Windows 主机实测，不把 macOS/POSIX 证据外推。Node 使用标准内置 SQLite 事务作为锁原语，没有业务表；Rust 使用标准库 File 锁并声明 rust-version 1.89。本轮未新增第三方默认依赖，不承诺跨语言互开或分布式锁。Rust target 在归档前清理。
