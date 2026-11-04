## 第一批 协议事实

- [x] TypeScript/Python/Rust 保留明确停止原因；非 length 的旧式 function_call 拒绝；TS generation 同步拒绝 stop 夹带工具调用。
- [x] 源码复核 core 的拒绝路径不会创建工具派发批次，length 和已生效 stop 的优先级保持。
- [ ] 调整现有协议测试中固化旧 stop/legacy 行为的断言，并增加真实 wire 零工具派发反例。
- [ ] 三语言原生与共同协议验收。

## 第二批 原输入与前缀

- [x] TS 原输入/调用/请求归属集中在 session-records，委派读取包含 input 冻结的 skills。
- [x] Python/TS/Rust 新 interactive 输入按原 input binding 构造模型前缀，原截取范围不随新 knowledge 数量变化。
- [x] Python/TS 公开消息使用持久公开身份；ask、压缩复用原历史边界。
- [x] TS/Python 保留回答的来源按各原输入 binding 计算；Rust 已有同类检查，源码核对后保持。
- [x] 模型消息投影移到各语言现有 history；Rust 绑定解析移到 session_configuration，Python 材料选择复用纯函数。
- [ ] knowledge 0↔1/多条、有无 configuration、旧来源撤权、真实 payload、旧冻结 request、ask、压缩、rewind、冷开验证。

## 第三批 加载与关闭所有权

- [x] Python/TypeScript 全局门只协调结构操作与任务登记，单 Journal 冷加载/初始化不持全局门；Rust 共享读锁路径经源码核对保留。
- [x] recover 捕获原对象及装载时初始化状态，create/delete/close 保留身份与受控 I/O 所有权。
- [x] resume 登记随共享 task 完成清理；MCP 初始化取消关闭已进入资源。
- [x] 纯源码推演同 ID 创建/删除/重建、等待者取消、close 与 gate/key/storage 锁顺序，修正 close 持 gate 等待删除任务的死锁风险；TS session close 等待恢复与执行任务全部收尾再报告失败。
- [ ] 原冷加载阻塞探针、创建持久回执、recover 原对象门闩、删除失败/重建/close、重复取消验证。
- [ ] 三语言原生、共同合同、实际分发包消费；更新最终验收证据后归档。

## 本轮状态

2026-11-02：用户明确暂不测试。本轮未运行测试、探针或构建，历史 488/387 等结果不作为这些新补丁的验证证据。静态检查包括 Python AST 解析、TypeScript `tsc --noEmit --incremental false`、Rust rustfmt stdin 解析（不写文件、不编译、不生成 target）及 `git diff --check`。实现与静态复核完成不等于行为验收通过。

Rust 工具 close 跨 timeout/abort 的资源所有权、TS SSE 写出、错误 body 分块、Tool schema 可变定义、Journal 校验和冷重放等剩余项按原审查独立处理，不混入本 change。
