# Python 实现验证记录

## 2026-10-26：日志进程持久性与模型连接复用

两项 Python 内部 change 分别完成并归档，不改变根功能和 HTTP 合同：

| Change | 实现 | 失败与恢复证据 |
|---|---|---|
| [fix-journal-process-durability](../openspec/changes/archive/2026-10-26-fix-journal-process-durability/proposal.md) | Journal 使用无缓冲二进制追加，完整写出后发布，仍无 await | 旧实现下，真实子进程确认接纳或结果后 SIGKILL，重开均 session-not-found。修复后保留原 submissionId、输入、接纳时间、deadline 及完成结果；未完成输入可显式恢复，完成输入不重采样。短写成功、部分失败和零进展均验证 |
| [reuse-model-http-client](../openspec/changes/archive/2026-10-26-reuse-model-http-client/proposal.md) | 协议实例惰性复用 aiohttp 池、每请求 headers、DummyCookieJar；core 只关闭自建默认协议 | 本地服务验证三次顺序请求复用同一 transport，另两次并发请求各自携带 BYOK；Set-Cookie 不跨请求。101 请求 gate 在默认池限制下超时，使用 TCPConnector(limit=0) 后全部到达，容量仍由 core 管理。HTTP/流错误及取消释放响应；活动流下 core.close 有限返回，观察器和池清理。session/protocol 清理单独失败及同时失败仍释放卷，共享 close 得到同一失败对象 |

仓库根执行：

```sh
python/.venv/bin/python -m pytest -q python/tests/test_process_durability.py python/tests/test_journal.py
# 9 passed

python/.venv/bin/python -m pytest -q python/tests/test_protocol.py python/tests/test_protocol_lifecycle.py python/tests/test_audit_definition.py python/tests/test_journal.py python/tests/test_process_durability.py
# 26 passed

python/.venv/bin/python -m pytest -q python/tests
# 91 passed in 4.34s
```

Python 环境为本机 `.venv` 的 Python 3.15；没有改变项目 Python 3.11+ 的声明。实际 SIGKILL 覆盖接纳和完成两个边界，不调用 close，不伪装成关闭重开。无缓冲 write 只保证写入交给操作系统，没有逐提交 fsync；本轮没有断电实验。

连接测试使用本地 aiohttp 服务，MCP 仍为受控客户端测试；没有真实 BYOK、IAM 或容器运行验收。独立使用 `ChatCompletions` 时由宿主先结束消费再 close，关闭池不保证抢占任意消费者任务。

语言目录执行 `openspec validate --all --strict --no-interactive`；两个完成 change 归档前共 4 项通过，归档后当前规格及 change 2 项通过；`openspec validate --archived --strict --no-interactive` 检查两个归档任务均完成，也为 2 项通过。这是两项修复归档时的检查记录；当时存储迁移尚未实施。后续完成情况见下节。


## 2026-10-26：文件存储移出事件循环

[move-storage-off-event-loop](../openspec/changes/archive/2026-10-26-move-storage-off-event-loop/proposal.md) 使用每 session 的 asyncio 存储锁和标准库线程文件操作。候选校验、records/seq 和观察事件仍归事件循环；授权、模型、工具及 advance 等待不持锁。等待者连续两次取消，已取得所有权的追加仍写完并发布或故障，再释放锁；close 等待待定 I/O 和临界区后关闭 Journal、释放卷。

[test_async_storage.py](../tests/test_async_storage.py) 的 23 项受控测试覆盖真实 file.write 的挂起、短写、部分写失败和完整落盘后抛错不明；写入挂起期间另一 session 和 loop 任务推进，同 session 等锁后重读去重/active slot；未写完前投影、seq 和通知不发布；重复取消后 abort/core.close 接管；旧 block/stop/success 排队后不能覆盖本地关闭；loop resume 最后一批写入完成也不能复活 ready 或 timer。目录 prepare 取消不登记卷，同卷并发工厂只保留一个 owner。load/repair/扫描及附件文件操作均经门控；大附件成功和取消检查模型工具消息配对及迟到证据不采用。

[test_process_durability.py](../tests/test_process_durability.py) 新增第三个真实 SIGKILL 边界：大附件和对应工具观察消息已确认、第二次模型请求已启动时，直接强杀而不 close。重开先只读检查附件长度/摘要及工具消息恰好配对一次；显式 resume 沿原冻结请求重发模型，工具不重做。原接纳和完成结果确认后强杀的两项仍通过。该证据针对进程终止，未做内核故障或断电实验。

仓库根执行的最终结果：

```sh
python/.venv/bin/python -m pytest -q python/tests/test_async_storage.py python/tests/test_lifecycle_audit.py python/tests/test_runtime_audit.py
# 34 passed in 1.68s

python/.venv/bin/python -m pytest -q python/tests
# 115 passed in 4.80s
```

归档前语言目录执行 `openspec validate --all --strict --no-interactive`，当前规格和本 change 为 2 passed、0 failed。父源码与新增 await 边界对抗审查完成，最终三语言 HTTP/SSE/SIGKILL 联测在 loop 恢复关闭修复后通过：13 组稳定可观察结果完全一致；命令与覆盖范围见[根实施矩阵](../../docs/implementation-matrix.md)。本 change 已由 CLI 以 `--skip-specs` 归档，保留预先合并的当前规格。归档后严格校验当前规格 1 passed、归档 change 3 passed，均无失败。共同受控检查不替代真实 provider、IAM、Docker 或断电验收。

本地 1 ms 心跳单次测量见 [design](../openspec/changes/archive/2026-10-26-move-storage-off-event-loop/design.md)：受控 150 ms 追加最大循环间隔从 155.15 ms 降至 1.18 ms；5000 批约 10 MiB 回放从 60.54 ms 降至 13.76 ms。回放仍竞争 GIL，提交 JSON 克隆、引用校验和编码仍占用事件循环；512 KiB 单批约 2 ms 的 CPU 间隔没有消失。8 MiB 附件写读和 1000 目录扫描也记录前后耗时与间隔，不将本地 SSD 数字当作性能保证。没有新增依赖、actor/队列框架、持久格式、逐提交 fsync 或跨进程写锁。

## 2026-10-26：Python SDK 公开边界复核

服务的运行态及装配映射使用私有属性；装配时复制 channel、工具与 endpoint 的 JSON 定义，工具参数校验器与公开 spec 使用不同副本。[定义隔离测试](../tests/test_sdk_definition_isolation.py)和工具定义回归覆盖调用方修改原对象后已采用定义仍不变。独立包消费从真实 sdist 构建 wheel，默认无 MCP 及显式安装 MCP extra 两条路径均已通过；执行 generation、workflow/native tool，并验证关闭重开后的原结果与去重。整个过程保持 `0.1.0`，没有正式发布。

`WorkflowContext` 的 `_open`、`_changed`、`_observed`、`_requested` 状态及 `_check()`、`_authorized()`、`_settled()`、`_obtain()` 生命周期辅助均为内部成员；部署回调保留 `input`、`deadline_at`、`scheduled_at`、`signal`、`request()`、`investigate()`、`save()` 和 `finish()`。回归测试确认内部控制项不出现在业务接口上。`Session` 和 `Submission` 的公开句柄字段未发现同类内部运行态暴露。

验证命令与结果：

```sh
python/.venv/bin/python -m pytest -q python/tests
# 118 passed in 4.46s

cd python && .venv/bin/python scripts/check-package.py
# 从标准 sdist 构建 0.1.0 wheel，干净 venv 非 editable 安装及默认 consumer 验证通过
```
