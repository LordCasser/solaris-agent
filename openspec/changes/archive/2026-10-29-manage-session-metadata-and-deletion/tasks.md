# Tasks

## TypeScript

- [x] 在 session 首次创建提交中原子保存 metadata，提供获准的 list/view 与静止删除；实现设计见 [TypeScript 文档](../../../../typescript/docs/README.md)。
- [x] 验证创建写入中断不出现 metadata 半态、同 ID 重试不覆盖 metadata、业务 ID 不自动唯一、list/view 授权范围正确。
- [x] 对抗验证 delete 与新输入、在途调用、队列、活动 loop/child、关闭和存储失败竞争；活动工作只能明确拒绝，成功删除先隐去后清理且重启不复现。
- [x] 运行相关回归，并从源码目录外消费实际 npm 分发产物。

## Python

- [x] 原子保存首次 session metadata，实现授权 list/view 和静止删除；实现设计见 [Python 文档](../../../../python/docs/README.md)。
- [x] 验证相同 session ID 幂等保留初值、业务 ID 可重复、主体/channel 隔离和 metadata 查询不启动恢复。
- [x] 验证删除对活动调用、排队输入、loop、子工作不隐式取消；关闭/删除/新提交竞争、清理中断及恢复后保持不可见。
- [x] 运行相关回归，并从源码目录外消费实际 sdist→wheel 分发产物。

## Rust

- [x] 在初始化记录中原子保存 metadata，增加授权 list/view 与空闲 session 删除；实现设计见 [Rust 文档](../../../../rust/docs/README.md)。
- [x] 验证同 ID 重试不覆盖、重复业务 ID 合法、列表/视图无跨主体泄露及重新打开的 metadata 一致性。
- [x] 对抗验证删除和 session 提交/loop/子工作/关闭竞争、拒绝时无副作用、移出可见集合后的文件清理失败与重启。
- [x] 运行相关回归，并从源码目录外消费实际 crate 分发产物；验证后清理本项目 `target/`。

## Acceptance

- [x] 三语言共同对照 metadata 的持久接纳/读取、list 授权、delete 可见性先行及忙碌拒绝结果。
- [x] 验证完整删除后同一存储位置不再被 list/open/recover 找回；分别记录受控故障和真实进程联调证据。
- [x] 只有三语言实现、失败/恢复验证和实际分发包源码外消费全部完成后，才合并根合同、更新实现矩阵并归档。


## 验收证据（2026-10-29）

TypeScript npm test 369 项、check、实际 tarball 源码外消费通过；Python pytest 470 项、默认/MCP 的 sdist→wheel 源码外消费通过；Rust 默认/MCP 全套、examples、fmt 和实际 crate 源码外 consumer 默认 10 项/MCP 11 项通过。Rust 最后的 DELETE no-store 响应头修正经 HTTP 专测、examples 和分发消费复验。

新增共同 session management 11 项验证首次 metadata、幂等保留、重复业务 ID、省略/非法输入、冷读、忙碌无隐式取消、冷未完成工作、workflow、不可用旧实现删除及同 ID 显式重建。共同 workflow 15、delegation 4、configuration 3、model/usage 23、HTTP 15、Journal 8、timeline 4、storage ownership 7、rebind 10、activity 8、reasoning 10、context 9 和本项 11，合计 127 项三语言均通过。检查已接入 CI，未宣称远端 CI 已执行。

原生失败/竞争覆盖迟到 delete/submit 授权不能影响同 ID 新对象、未启动/等待/已停止 loop、清理失败后不可见、观察退出与关闭等待删除 I/O。Rust 授权后的删除由 owned task 持有生命周期 gate，调用方取消不丢失收尾；Python 拿到 storage 锁后再核对 server 关闭，避免关闭快照之外启动 I/O。失败路径使用受控 I/O 故障；共同进程检查使用真实本机 HTTP/进程和 SIGKILL，不代表生产 IAM/provider 或主机断电保证。版本保持首次正式发布前 0.1.0。
