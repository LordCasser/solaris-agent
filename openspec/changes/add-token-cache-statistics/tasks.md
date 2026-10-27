## 1. Design

- [x] 1.1 明确 token 与缓存统计 的最小范围、Grow 依据、共同合同与版本影响。
- [x] 1.2 编写共同宏观设计及三语言原生设计，区分未来能力和当前实现。
- [x] 1.3 完成设计对抗审查、链接、数值示例和 OpenSpec strict 校验，记录验证范围。

## 2. TypeScript

- [ ] 2.1 实现 逐字段 finalFields、原子合并、固定快照、范围解析、Metric/缓存比率及 HTTP，补充 TypeScript native-runtime 规格；设计见 [本语言文档](../../../typescript/docs/model-identity-and-usage.md)。
- [ ] 2.2 验证 临时/最终/未知/零、非法更新、重复与冲突、精度溢出、loop 多轮、父子/摘要、快照与授权竞争、写入中断与重启，证据写入 [development](../../../typescript/docs/development.md)。
- [ ] 2.3 完成相关回归、类型检查、示例与实际 tarball 源码外消费。

## 3. Python

- [ ] 3.1 按 asyncio/线程文件边界实现 逐字段 finalFields、原子合并、固定快照、范围解析、Metric/缓存比率及 HTTP，补充 Python native-runtime 规格；设计见 [本语言文档](../../../python/docs/model-identity-and-usage.md)。
- [ ] 3.2 验证 临时/最终/未知/零、非法更新、重复与冲突、精度溢出、loop 多轮、父子/摘要、快照与授权竞争、写入中断与重启，包含取消 await 与存储完成竞争，证据写入 [validation](../../../python/docs/validation.md)。
- [ ] 3.3 完成相关 pytest、示例及实际 sdist→wheel 源码外消费。

## 4. Rust

- [ ] 4.1 复用 Records/Arc、Attempt 与原提交所有权实现 逐字段 finalFields、原子合并、固定快照、范围解析、Metric/缓存比率及 HTTP，补充 Rust native-runtime 规格；设计见 [本语言文档](../../../rust/docs/model-identity-and-usage.md)。
- [ ] 4.2 验证 临时/最终/未知/零、非法更新、重复与冲突、精度溢出、loop 多轮、父子/摘要、快照与授权竞争、写入中断与重启，包含旧快照、future 丢弃与关闭，证据写入 [development](../../../rust/docs/development.md)。
- [ ] 4.3 完成默认/MCP 相关回归与实际 crate 源码外消费；最终验收后清理本项目 target，保留锁文件和全局缓存。

## 5. Acceptance

- [ ] 5.1 三语言执行共同受控脚本，比较配置拒绝、授权、持久恢复及公开输出；统计 change 另对比相同数字 fixture 与 HTTP。
- [ ] 5.2 独立对抗验证完成，相关回归通过；受控测试和真实联调分别记录。
- [ ] 5.3 三语言全部完成后才合并当前 specs、更新实现矩阵和 0.1.0 映射并归档。

本轮只设计和 spec，运行时任务均未完成；不执行构建或运行验证，不归档。

## Design Review — 2026-10-27

- 6.1 Sol 只读对抗审查通过：核对冻结 selected key、wire 别名隔离、配置内容身份、逐字段最终确认、loop 全轮与调查命名空间、共享 turn 范围、固定快照及基础读取授权。
- Luna 核对两 change 的结构、原有 MODIFIED 场景保留、本地链接和未实现标记；196 条相对路径链接无缺失。缓存算例的 90%/10% 覆盖与明确零后 9% 均一致，不混用 Grow display cache 与 KV-cache token。
- 根 OpenSpec strict 10 项通过，三个语言目录各 1 项通过；git diff --check 通过。这些是设计与文档验证，不是运行时验收。
- 未修改运行时、当前已交付 specs、版本映射或历史归档；未构建、运行语言测试、打包消费或真实 provider/MCP 联调。
