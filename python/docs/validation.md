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

## 2026-10-26：已提交工具事实与调查 end

实现根 [add-committed-tool-facts](../../openspec/changes/archive/2026-10-26-add-committed-tool-facts/proposal.md) 与 [add-workflow-end-tool](../../openspec/changes/archive/2026-10-26-add-workflow-end-tool/proposal.md) 的 Python 路径。role.end 锁定 JSON schema，本机 end 沿原执行、证据、配对及停止门完成调查；公开 Session/WorkflowContext 只读事实与分片读取使用原闭合 call 的 commitSeq、验证参数及证据，不依赖私有日志消费或新增账本。原 workflow 恢复测试已改为 end 候选，原直接 request、interactive 与 generation 行为保留。

[test_tool_facts_end.py](../tests/test_tool_facts_end.py) 的 42 项新增测试覆盖：workflow 和 loop 首次 end 无额外采样；schema/prompt 装配隔离与 modelTools 自动保留；缺少 schema、普通文本结束、非法参数、混合或多个 end 全量未执行配对及原额度纠正；本机及受控 MCP 的成功/明确错误；大参数与候选附件、完整 JSON 分片还原、固定边界分页、较小页将 inline 改为 ref、范围与游标错误；按两个工具各自来源检查当前 read 权、撤权和跨输入拒绝；证据、回执、调查终态和父检查点四个持久边界恢复；证据后取消保留证据但不成功、child 终态后父取消不发布业务结果、回执后撤销 end 权限不提交调查成功；从派发前到调查终态前七个 end 权限检查点分别注入拒绝与未知，明确拒绝保持结构化状态和配对，未知阻塞并复用原调用恢复；调查较早期限在最后 end 授权等待中到达时，提交锁内按 deadline 取消；授权未知阻塞并仅在显式 resume 后继续原 key/deadline；损坏终态与 call 关联被拒绝；阻塞压缩保留 end schema 与 system 义务。Session 终态重开只读不采样、不执行、不 resume。

另一个真实子进程测试在 end 已完成、父检查点尚未保存时直接 SIGKILL，不调用 close。重开从公共 tool_facts 读取相同边界、callRef 和原候选，然后显式 resume 完成父业务结果，模型调用保持零。该实验只覆盖进程终止；没有逐提交 fsync、内核故障或断电实验。

最终命令与证据：

```sh
cd python
.venv/bin/python -m pytest -q tests
# 160 passed in 6.16s
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl (with MCP extra)
openspec validate --all --strict --no-interactive
# spec/native-runtime: 1 passed, 0 failed

cd ..
python/.venv/bin/python scripts/check-workflow-contract.py python
# 1 implementations: 10 workflow scenarios passed
```

wheel 从 sdist 构建后安装到源码目录外的新 venv，移除 PYTHONPATH。默认路径明确确认未安装 MCP；公开 SDK 完成三阶段调查，每阶段先成功本机 lookup 再 end，父流程逐阶段读取事实并保存检查点，6 次模型采样、3 次该流程的工具执行；关闭重开读取三个原调查边界不增加调用。MCP extra 路径另外通过已安装 wheel 的官方 MCP 类型和受控 ClientSession 完成 lookup→end→父业务校验。该记录是受控 MCP，不是远端业务 MCP、provider、真实 IAM 或容器验收。

版本保持 `0.1.0`，没有正式发布。公开调查结果由 text 改为 ToolValue 候选，宿主需添加 end schema 并改用 candidate。内部 call 新增结构化结果、commitSeq 和可选参数附件，不提供旧内部格式兼容层；部署仍须以准确 implementation_hash 标识原代码。两个根 change 的跨语言验收及归档由根任务单独记录。

## 2026-10-26：调查遗漏 end 的有限纠正

实现根 [correct-missing-workflow-end](../../openspec/changes/archive/2026-10-27-correct-missing-workflow-end/proposal.md) 的 Python 路径。仅 workflow / loop investigate 的 `stop=stop` 且无工具调用结果进入纠正；完整原结果不变，非空 assistant 正文、固定 system 反馈和消费原请求位置在同一 active commit 保存。提交锁内重读 request/turn 并复查资格、停止及调查较早期限，然后继续原循环。没有新输入、授权、工具回执、纠正计数器或额外额度；有效 end 仍不追加采样，direct request、interactive 和 generation 沿原行为。

[test_missing_end_correction.py](../tests/test_missing_end_correction.py) 的 29 项测试覆盖未取证 text→native lookup→end、已取证 text→end 复用工具结果、workflow / loop、多次及空正文、原模型调用上限和 context-budget、stop 携带工具调用的 invalid-output、原结果/纠正批次/下一冻结请求三个持久边界恢复，以及提交前取消、关闭、明确撤权、未知授权 blocked 后显式恢复和调查较早 deadline。另有四个组合验证：已保存结果取回或纠正前授权等待中，较早 child deadline 到达且授权返回明确拒绝或未知，均先按 deadline 取消。修复前四项均失败；修复后授权检查沿原 request.owner/turn deadline 在等待前后比较父子有效期限。纠正后下一请求另覆盖许可后、凭证后和 attempt 登记后三处既有授权等待，分别返回拒绝或未知时也由原 child deadline 优先取消，六项均未派发第二次模型请求。实际阻塞压缩测试验证固定反馈进入摘要原文，不被当成新的 accepted input，压缩后的主请求保留 end schema 与 system 完成义务。

另一个真实子进程在 lookup 已成功、text 已纠正、下一冻结模型请求已启动时直接 SIGKILL，没有调用 close，也未改写终态。现有 end 恢复测试另加 terminal-expired 边界，确认已成功的 child 在恢复时不会因自身期限已过而被取消；父期限仍有效时复用原候选继续保存检查点，不重新采样。重开先只读检查反馈恰好一次和未完成状态，显式 resume 后使用与强杀前相同的 payload，仅执行剩余 end，成功 lookup 不重做。该实验只证明进程终止恢复，不包含内核故障或断电保证。

```sh
cd python
.venv/bin/python -m pytest -q tests
# 189 passed in 6.56s
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl (with MCP extra)
openspec validate --all --strict --no-interactive
# spec/native-runtime: 1 passed, 0 failed
```

包验证仍从实际 sdist 构建 wheel，安装到源码外的干净 venv 并移除 PYTHONPATH。默认无 MCP 和 MCP extra 两条路径均通过新增的 text 纠正→native lookup→end 场景；三阶段调查共 7 次模型采样、3 次调查 lookup，父流程逐阶段读取事实并持久推进，终态重开只读不增加调用。MCP 路径仍为官方类型与受控 ClientSession，不代表真实远端 MCP、provider 或 IAM 联调。版本保持 `0.1.0`，没有正式发布。
