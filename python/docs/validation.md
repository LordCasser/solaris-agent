# Python 实现验证记录

## 2026-10-30：SDK 读取生命周期与响应正文存储

事实页/值读取现在在来源授权等待前后复核基础 read、owner 与原 stored session 生命周期；授权等待期间删除并同 ID 重建时，旧句柄的 inline、artifact 和空页读取均失败。`response()`/`context()` 在解析 requestRef 前先执行基础 session read；完全撤销 read 后，已知与未知引用返回相同 403，基础 read 通过后的冻结来源拒绝仍为 403、未知引用仍为 404。对抗性测试也验证 interactive child 事实使用 child 自身 turn 且返回真实 conversationId，并验证 workflow 每条事实同时保留真实 conversationId 和 investigationRef。recover 快照与并发删除测试额外确认删除目录在首次及 cold recover 后均未重建；该路径原有实现已满足条件，无需生产代码变更。

```sh
.venv/bin/python -m pytest -q tests
# 480 passed
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed: solaris_agent-0.1.0
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed: solaris_agent-0.1.0 (with MCP extra)
python ../scripts/check-large-response-contract.py python
# python: large response, escaped blocks, cold reads and next payload passed
```

R02 采用 Journal codec 消重：非空 canonical response blocks 写入既有 artifact，Request 的 `resultBody` 保留稳定 ref/长度/摘要；落盘的 request、assistant history 和 interactive terminal 只保留响应引用，Records 在热态保持完整逻辑结构，冷回放先校验并 hydrate artifact 再验证历史与引用。工具调用空正文仍内联，不创建空 artifact。测试注入真实 artifact 写入 OSError，确认原 attempt 终止为 `storage-failed`、输入失败且 provider 只调用一次；另验证非法路径 ref 不触发文件读取、冲突正文与损坏/缺失 artifact 拒绝冷开。共享真实 HTTP/SSE consumer 覆盖 300 KB、500 KB、转义正文及 reasoning 顺序、冷读、下一轮 payload、历史和输出相同，所有 JSONL 行仍不超过 1 MiB。

读取修复部分覆盖旧句柄授权等待期间删除及同 ID 重建，R03 child facts 与 R06 workflow identity 已纳入原生回归；R01 recovery 并发删除场景在首次与 cold recover 后都确认没有重建目录。默认与 MCP 包均由当前源码构建 sdist 和 wheel，在源码目录外新环境安装并运行公开 API consumer；版本保持 `0.1.0`。

追审补充：新增 `test_recover_snapshot_does_not_resume_same_id_replacement_after_close`，以 A/B execute 授权门闩和模型启动事件固定顺序：旧 recover 在 A 等待期间删除旧 B、同 ID 创建并接纳新 B，等待模型启动后 close；放行 A 后比较新 B Journal 字节及调用数，再显式 resume 并完成原输入。该测试覆盖旧 recover 不跨越新对象 close 的身份边界，补充上文仅覆盖删除目录不重建的恢复/删除竞争记录。

```sh
.venv/bin/python -m pytest -q tests/test_session_metadata_delete.py -k recover_snapshot_does_not_resume_same_id_replacement_after_close
# 1 passed, 14 deselected
.venv/bin/python -m pytest -q tests/test_session_metadata_delete.py
# 15 passed
.venv/bin/python -m pytest -q tests
# 488 passed
```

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

实现根 [add-committed-tool-facts](../../openspec/changes/archive/2026-10-26-add-committed-tool-facts/proposal.md) 与 [add-workflow-end-tool](../../openspec/changes/archive/2026-10-26-add-workflow-end-tool/proposal.md) 的 Python 路径。具名 configuration 的 `end` 锁定 JSON schema，本机 end 沿原执行、证据、配对及停止门完成调查；公开 Session/WorkflowContext 只读事实与分片读取使用原闭合 call 的 commitSeq、验证参数及证据，不依赖私有日志消费或新增账本。原 workflow 恢复测试已改为 end 候选，原直接 request、interactive 与 generation 行为保留。

[test_tool_facts_end.py](../tests/test_tool_facts_end.py) 的 42 项新增测试覆盖：workflow 和 loop 首次 end 无额外采样；schema/prompt 装配隔离与 end 自动注入；缺少 schema、普通文本结束、非法参数、混合或多个 end 全量未执行配对及原额度纠正；本机及受控 MCP 的成功/明确错误；大参数与候选附件、完整 JSON 分片还原、固定边界分页、较小页将 inline 改为 ref、范围与游标错误；按两个工具各自来源检查当前 read 权、撤权和跨输入拒绝；证据、回执、调查终态和父检查点四个持久边界恢复；证据后取消保留证据但不成功、child 终态后父取消不发布业务结果、回执后撤销 end 权限不提交调查成功；从派发前到调查终态前七个 end 权限检查点分别注入拒绝与未知，明确拒绝保持结构化状态和配对，未知阻塞并复用原调用恢复；调查较早期限在最后 end 授权等待中到达时，提交锁内按 deadline 取消；授权未知阻塞并仅在显式 resume 后继续原 key/deadline；损坏终态与 call 关联被拒绝；阻塞压缩保留 end schema 与 system 义务。Session 终态重开只读不采样、不执行、不 resume。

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

版本保持 `0.1.0`，没有正式发布。公开调查结果由 text 改为 ToolValue 候选，宿主需添加 end schema 并改用 candidate。内部 call 新增结构化结果、commitSeq 和可选参数附件，不提供旧内部格式兼容层；部署仍须以准确 implementation_hashes[channel] 标识原代码。两个根 change 的跨语言验收及归档由根任务单独记录。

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

## 2026-10-27：timeline 分支、rewind 与共享上下文索引

实现根 [add-timeline-branch-rewind](../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md) 的 Python 路径；本语言实现 change 为 [implement-timeline-branches](../openspec/changes/archive/2026-10-27-implement-timeline-branches/proposal.md)，已在父级完成跨语言复核后归档。版本保持 `0.1.0`，没有正式发布。内部日志新增不可变 node/history 与 branch/point/current/receipt，不提供旧卷迁移或格式兼容层；原卷离线保留，新目录运行本轮格式。

`timeline.py` 使用持久 treap 保存记录版本，以最多 32 项叶块的平衡序列保存消息引用及路径。各完整 node 保留树 root，没有每 node 整份 dict 快照。消息历史索引、稀疏输入与具体调用查找从完整 JSONL 增量派生。候选版本供完整校验，文件线程确认后才发布；原 Journal 的整 dict 候选复制、完整校验和冷启动扫描仍属 D-J01，不把局部索引成本写成整个提交的复杂度。

本轮 [test_timeline.py](../tests/test_timeline.py) 共 20 个用例（含 5 个回执参数化反例）。根任务证据对应如下：

| 根任务 | 原生证据 |
|---|---|
| 3.1、3.2 | `test_branches_keep_old_payload_pages_receipts_and_rebuild`：A3/A4/B4、冻结分支再分叉、旧 requestId、CAS、原回执、固定页与旧 payload；`test_workflow_parent_safe_point_and_fresh_continuation_inherits_facts`：child end 未被父 save 采用时不发点、忙拒绝、取消后独立新 submission、不重跑 parse/initial、原 owner 与事实继承 |
| 3.3 | `test_rewind_caller_cancellation_does_not_undo_thread_commit`：线程挂起时重复取消等待者仍确认原提交；`test_failed_rewind_append_never_publishes_candidate_and_repairs_tail`：半行失败不发布、faulted、重开修复后重试；`test_branch_authorization_excludes_sibling_and_cancel_race`：旧取消授权等待后切换、冻结精确 turn 重试、来源及完整参数撤权、旧输入/SSE/重复接纳固定边界。既有 `test_async_storage.py` 继续验证 close 等待在途线程和锁后复查；`test_process_durability.py`、`test_missing_end_correction.py` 的真实 SIGKILL 场景继续通过 |
| 3.4 | 实际 sdist 构建 wheel，源码外全新 venv 分别安装默认依赖与 MCP extra，移除 PYTHONPATH；公开 consumer 完成 A1/A2→B2、固定旧分支页、回执重试、终态重开；既有三阶段调查和受控 MCP consumer 保留 |
| 3.5 | `test_summary_notes_and_rolling_projection_use_original_gaps` 覆盖 from/内部/to/count 四种 notes；`test_same_message_root_separates_candidate_adoption_and_old_frozen_payload` 覆盖相同消息 root 的候选/采用状态、旧请求不漂移、采用前点不继承未来摘要、重开及摘要存在但原文丢失拒绝。既有 `test_compaction_recovery.py` 覆盖滚动摘要、原输入恰一次、工具闭合、在途摘要原 payload/期限恢复、候选已保存后无重复采样采用、取消后迟到候选不采用 |
| 3.6、5.5 | `test_empty_forks_share_exact_version_and_sequence_allocations_are_bounded`：80 次空分叉始终同一 Version，不增加 node root；8192 项序列追加的分配数小于 `3*height+3`，末尾两项定位访问少于 `3*height`。`test_persistent_sequence_shared_tail_and_sparse_payload_reads`：5000 条历史、2 个保留输入、5 条固定尾部；实际模型投影读取不超过 10 条原消息、滚动范围选择不超过 6 条、下一摘要准备少于 20 条，不读取已替换的大段 assistant/tool 正文。`test_complete_path_oracle_matches_hot_and_cold_versions` 独立展开 JSONL parent 链逐版本比较热态索引及冷重建；`test_damaged_original_node_or_message_rejected_on_reopen` 验证原 node/message 缺失拒绝 |

完整 JSONL 还注入活动 interactive turn 与未被父 save 采用的 child end 安全点，`test_forged_safe_points_into_active_turn_or_unadopted_child_fail_cold_replay` 均按 corrupt-session 拒绝。`test_malformed_rewind_receipt_rejected_by_cold_replay` 分别删除新 branchId、修改 pointId/operationId/from.head/commitSeq，均在重开拒绝；首次 node/branch 序号绑定实际批次，旧回执不依赖后来 current。`test_rewind_never_resumes_closed_or_read_only_runtime` 断言 rewind 只作目标 rewind/read 授权、保持 ready=false；新接纳仍须宿主显式 resume。`test_rewind_requires_current_read_even_when_target_has_no_tool_calls` 覆盖没有工具依赖时独立目标 read 权拒绝，不能仅以 rewind action 通过代替读取权。

```sh
cd python
.venv/bin/python -m pytest -q tests
# 209 passed in 7.13s
openspec validate --all --strict --no-interactive
# change/implement-timeline-branches 与 spec/native-runtime：2 passed
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl (with MCP extra)
```

[共同 HTTP fixture](../scripts/timeline-contract-server.py) 只装配公开 SDK/HTTP。父级独立执行根 `scripts/check-timeline-contract.py` 的真实本地 HTTP/SSE、受控 provider、workflow 续行、进程 SIGKILL、滚动压缩与分叉比较；其最终跨语言结果由根验收记录维护。以上原生测试与本地 fixture 不代表真实 provider、远端业务 MCP、真实 IAM 或主机断电验收。

### SDK/HTTP 基础读取门补充

`test_http_fixed_prefix_reads_do_not_authorize_revoked_suffix` 使用真实 aiohttp HTTP/SSE adapter：先保存公共 prefix，再执行 suffix 的 secret 来源工具，撤销该来源及具体参数的读取权。重新打开 SDK 句柄、HTTP 原输入、原输入 SSE、固定 head/untilCommit 消息页及旧 requestId 重试均成功；suffix 输入/SSE、完整消息和当前 session view 仍返回 403。另分别拒绝基础 read 和错误 owner，固定 prefix 也必须 403。

句柄打开仅检查 owner 和锁定 knowledge 的基础 read，不预先授权当前分支全部工具闭包。HTTP 不再使用仅 owner 的 access=None 绕行；取消仍使用独立 cancel 权。view 按当前完整范围、input/SSE/重复接纳按原输入固定范围、messages/safe-points 按捕获版本、facts 按原调查和逐调用完整参数完成具体读取授权。messages 不先调用 view 探测类型，SSE 的首事件、每次写入与心跳都重新检查原 requestId。

本次改动后全量 209 项通过（7.13 秒），默认依赖与 MCP extra 的实际 sdist→wheel 源码外 consumer 均重新通过；日志 `/tmp/solaris-python-timeline-http-scope-package.log`。该 HTTP 测试仍为本地受控 provider/IAM 回调，不代表真实外部服务权限联调。

## 2026-10-27：D-J01 Python Journal 候选与受影响校验

本轮独立于 timeline 功能交付，设计与访问/分配/CPU 证据见 [Journal 候选与校验](journal-candidate-validation.md)，实现 change 见 [optimize-journal-candidate-validation](../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)。包与 JSONL 格式维持 `0.1.0` 基线，没有新增依赖、产品开关或磁盘索引。

`test_candidate_validation.py` 新增 20 个参数化用例。三个实际运行 fixture 分别覆盖分支/旧回执、workflow 父子与 end 工具、阻塞压缩；每个完整批次分别进入优化 Journal 与保留原 `_validate` 的独立 Journal，再逐 key 注入损坏批次比较错误，核对旧 Records root、冻结 payload 与各自 JSONL 的 cold 重建。另有 mutable conversation→旧 call、旧 input→摘要读取者、compaction→旧 request 的反查；旧 request 前缀不能由新 history 重占；默认/falsey compaction 的缺失键新增、空 turn 的 `turn:` 映射新增；六种合法 falsey terminal 通过真实 commit、seq/faulted 和 cold 对照。同行审查找到的 `terminal:null` 发布后抽取异常已修复，派生元数据现在在追加前计算，确认后仅安装已计算状态。

半行与完整行丢回执用真实文件追加后抛错，确认 records、seq 和验证派生状态均不发布，faulted 阻止原对象继续写；重开分别保留旧批次或恢复完整新批次。坏中间消息行即使被最后一行恢复也被 cold 拒绝。原 `test_async_storage.py`、`test_timeline.py` 与生命周期/权限回归同时经过新热路径，继续覆盖重复 CancelledError、abort、close 等待线程所有权及锁后复查；本轮没有调整其超时/停止/授权语义。

```sh
cd python
.venv/bin/python -m pytest -q tests
# 229 passed in 8.29s（原 209 + 本轮 20）
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl (with MCP extra)
.venv/bin/python scripts/measure-journal-validation.py
# 256/1024 消息及等量 request：full reads 32897/524801；hot reads 2/2
# candidate复制树节点0；单写map/sequence节点7/6、8/8；反向边256/1024，逐消息边0
openspec validate --all --strict --no-interactive
# native-runtime、D-J01 及独立 D-J02 doc-only change：3 passed
```

两条包验证均由实际 sdist 构建 wheel，安装源码目录外的全新 venv、清除 PYTHONPATH 后运行公开 consumer；默认导入无 MCP，MCP extra 使用官方类型与受控客户端。日志分别为 `/tmp/solaris-python-dj01-package.log`、`/tmp/solaris-python-dj01-package-mcp.log`，测量原始 JSON 为 `/tmp/solaris-python-dj01-measurements.json`。Python 局部文档不代替父级共同 HTTP/workflow/timeline 验收。当前 conversation 的完整配对与存在读取、冷重建/GIL CPU 和真实存储成本仍有明确限制；本轮无真实 provider、远端 MCP、IAM 或断电验收。

TypeScript owner 完成 Python 只读对抗审查及新增 20 项复核；Python owner 对 Rust `validate_changes`/完整校验、COW 发布、history 投影和故障测试完成只读审查，未发现新增可复现阻断。本轮发现原基线同值旧 node 与 compaction 同批改写可使 full/hot 接受而发布后/cold 拒绝，已在[原生设计末尾](journal-candidate-validation.md)给出函数及精简步骤，另归 D-J02 设计登记；当前公开 runtime 不生成旧 node 写集，本轮不混入修复。D-J01 共同验收与归档仍由父级完成。

## 2026-10-27：D-J02 固定旧 node 的出生版本

[D-J02](../openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md) 从基线 `a650328` 独立实施。公开 `_Stored._commit()` 总是产生新 UUID head；Python 选择在 `Indexes.prepare()` 统一拒绝已有 node ID，包括相同 JSON，返回 `corrupt-session`/503。检查共用于 full/hot 和每个完整 cold 批次，位于文件追加与索引发布之前。没有改变 SDK/HTTP、JSONL schema、依赖或 `0.1.0` 版本，没有增加开关或状态表。

仓库新 `test_frozen_node_versions.py` 基于真实两轮 interactive、采用摘要及绑定原 head 的 replacement request。修复前运行 `.venv/bin/python -m pytest -q tests/test_frozen_node_versions.py -k existing_head`：**8 failed**，full/hot 对同值旧 node 单独、夹控制记录、夹合法摘要范围和夹越界摘要范围均接受，未按预期拒绝。原基线在确认后可改变旧 payload，甚至使它及 cold 返回损坏。修复后 23 项全部通过：同值/不同值均拒绝；seq/文件/records/root/旧快照/摘要 payload 不变且不 faulted；完整重复 node 中间行不能由完整尾行掩盖；正常新 head 保留原出生版本，部分追加和完整行丢回执均不发布候选，独立 cold 分别恢复旧/新完整 head；显式可写修复后可以继续追加。坏 sibling input 仍阻止新版本发布。公开 close/reopen 后仍 ready=false，rewind 不派发，显式 resume 后只执行新分支输入。

```sh
cd python
.venv/bin/python -m pytest -q tests/test_frozen_node_versions.py tests/test_candidate_validation.py tests/test_timeline.py tests/test_async_storage.py
# 86 passed in 1.39s
.venv/bin/python -m pytest -q tests
# 252 passed in 8.36s（原 229 + D-J02 23）
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl (with MCP extra)
openspec validate --all --strict --no-interactive
# native-runtime、D-J02 与未实施 D-J04：3 passed
```

默认和 MCP consumer 均从实际 sdist 构建 wheel、安装源码外的新 venv 并移除 PYTHONPATH，日志 `/tmp/solaris-python-dj02-package.log` 与 `/tmp/solaris-python-dj02-package-mcp.log`。这些是受控公开包消费和本地故障证据，不代表真实 provider、IAM、远端 MCP 或断电保证。TypeScript owner 独立复跑本语言新增 23 项并审查共享准备入口、局部派生及拒绝不污染；Python owner 只读核对 TS 的生产 Journal head 唯一性与实际压缩日志碰撞测试，以及 Rust 保留已有 path/resources 的修复、双写入顺序和 full/hot/cold 资源参数测试，未发现 D-J02 阻断。

审查还复现了不含 node 改写的 Python 全局 turn alias 来源问题：full/hot 接受新 input key 后，旧 payload 与旧 snapshot 抛 `KeyError('input:alias')`，独立 cold 拒绝。该问题仅登记为 [D-J04](../openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md) 待处理设计，未修改运行时。Rust 已采用 compaction 来源变化另列 D-J03。D-J02 只关闭旧 node 重绑路径，不宣称全部冻结违规均已消除。跨语言核对及共同检查已由父级汇总，Python/Rust 两个 D-J02 change 已统一归档。

## 2026-10-27：D-J03/D-J04 摘要采用与版本内来源

基线 `3975c40`。本轮分别完成 [D-J03](../openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md) 和 [D-J04](../openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md)，保持 `0.1.0`，未改 SDK/HTTP、持久 schema 或依赖；两项原生约束在共同验收后合入 native-runtime。

D-J03 原无 head 的 S1→S2 full/hot 两项红测均未拒绝；直接 `dict ==` 的 0→False 两项亦红。现复用 `digest()` 比较完整 JSON：仅允许未采用 object 首次补字符串 replacement；采用前基础与扩展字段保持，采用后全值冻结，字段类型也不能漂移。D-J04 仓库红测确认 no-head 同/异正文 alias 四项、固定 head alias 一项，以及 full/hot call alias 两项；后者从旧 View 抛 `KeyError('call:alias')`。明确缺失 head 的两个投影入口共四项也先红后绿。

修复复用 Records/Version 的持久 root 来源引用；global turns 仅证明已有及同批 turn 的唯一 input 归属，bound 身份不能改写，共享 calls map 删除。两个投影均先定位 candidate/birth head，旧 root 不借全局来源。新增 71 项覆盖候选/采用字段、类型、冷坏中间行、queued 首次绑定/正常新 turn、alias 分支与正文、旧快照、缺失输入/head、调用附件及坐标编码；实际线程追加的部分行/完整行丢回执、重复 CancelledError 和 close 均保持候选发布边界。正常来源读取和写入使用已有 treap 的期望 O(log R)，没有逐摘要全量来源扫描或新增账本。

```sh
cd python
.venv/bin/python -m pytest -q tests/test_frozen_sources.py tests/test_adopted_compaction.py
# 71 passed in 0.23s
.venv/bin/python -m pytest -q tests
# 323 passed in 8.55s（252 + 新增 71）
.venv/bin/python scripts/check-package.py
.venv/bin/python scripts/check-package.py --mcp
# 两条实际 sdist→wheel、源码外新 venv consumer 均通过
openspec validate --all --strict --no-interactive
# 归档前 native-runtime、D-J03、D-J04：3 passed
```

包消费日志为 `/tmp/solaris-python-dj03-dj04-package.log`、`/tmp/solaris-python-dj03-dj04-package-mcp.log`。TS/Rust owner 独立审查 Python 来源及摘要规则；Rust peer 找到的 bool/number 比较绕过已红绿修正。Python owner 只读审查 Rust 的候选保存→仅补 replacement 采用流程、common validator 全值规则及其 field deletion/cold/快照证据，未发现阻断。父级独立完成三语言 HTTP 13、workflow 15、timeline 4、Journal 8 共同场景；该结果不替代真实 provider、远端 MCP、IAM 或断电验收。运行时已冻结，四份原生 change 已由父级统一验收归档。


## 2026-10-27：provider/model 身份

基线 `e27bccc`，先完成模型身份再实现统计。`providers` 是唯一接入目录，角色与授权使用完整 key；原 request.model 固定 selected key，payload.model 固定 wireModelId（缺省目录 id）。目录名称后续斜线与 Unicode 保留，裸名与大小写不同的 key 不回退；恢复比较原完整 provider 配置。模型配置、测试、示例、消费者全部迁移，版本保持 `0.1.0`；不迁移旧卷或补造缺失身份。

身份阶段原 323 项迁移验证及 11 项新增定点通过；最终交付在隔离工作树 `/Users/lordcasser/.codex/worktrees/model-identity-usage/solaris-agent` 重跑。该树由基线逐函数合入本轮改动，未纳入原共享工作区的外部 delegation 特性。新树运行时 SHA256 清单为 `/tmp/solaris-python-model-usage-isolated-hashes.json`，core 为 `9519a308affdbeef8640191d95520305daad2bdd9d51a0167b61fa82e6c852f4`。

## 2026-10-27：字段确认与 session usage

新增 `usage.py` 在原 attempt 上合并五字段与 finalFields，从完整物理 journal root 做只读投影；不新增累计或范围账本。确认无值、未知字段、非法数值和冲突最终值整次拒绝；临时缓存不因之后 input/output 最终确认而一并升级。协议只把 usage object + choices=[] 视作最终帧，先验证 choices；缺失或非数组 choices 的三个反例不留下临时计量。

四 channel 定点覆盖真实摘要、loop 两轮同局部调查名、取消保存已确认字段、queued/discarded 零 attempt、旧快照、无目录/不可执行实现只读重开，以及来源/model 不可读但基础 read 允许的统计。原请求缺 requestRef/model/owner/purpose 的热候选、独立冷日志均拒绝；归属 JSON 类型变化不能绕过冻结。追加线程覆盖正常发布、半行和完整行丢回执，重复 CancelledError 与 close 不发布失败候选；读取不修尾或恢复执行。授权等待前捕获 root/seq，交付前再次检查基础 read 和 local close。

最终命令均在上述隔离树执行；测试显式令 PYTHONPATH 指向新树 src，消费子进程清除 PYTHONPATH，实际安装由 sdist 构建的 wheel：

```sh
PYTHONPATH="$PWD/python/src" python/.venv/bin/python -m pytest -q python/tests
# 369 passed in 8.74s（323 + 身份 11 + usage 31 + 协议 4）
PYTHONPATH="$PWD/python/src" python/.venv/bin/python python/examples/generation.py
# completed，受控模型输出通过
PYTHONPATH="$PWD/python/src" python/.venv/bin/python python/scripts/check-package.py
PYTHONPATH="$PWD/python/src" python/.venv/bin/python python/scripts/check-package.py --mcp
# 两条 Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl
cd python && openspec validate --all --strict --no-interactive
# native-runtime 与两份 change：3 passed
```

日志为 `/tmp/solaris-python-model-usage-isolated-pytest.log`、`/tmp/solaris-python-model-usage-isolated-default.log`、`/tmp/solaris-python-model-usage-isolated-mcp.log`。隔离首次默认 consumer 因安装 pip 继承 PYTHONPATH 而把源树 egg-info 误认为已安装，随后源码外 import 失败；消费脚本现于安装前清除该变量，双 consumer 均确认实际安装 wheel 后通过。此前共享工作区 MCP consumer 一次 native tool 终态断言失败后重跑通过，未定位为生产缺陷；最终隔离双消费通过。

TS peer 独立审查找到的缺省 usage 确认、缺 requestRef、local close 与 HTTP 授权组合问题均已修正并加入回归。Python owner 只读审查 Rust 的原 attempt 合并、范围投影、冻结字段、协议最终帧及两次基础授权；发现的 fresh request 缺身份绕过已由 Rust owner 改为无条件验证。跨语言共同脚本由父级在最终隔离树独立重跑及登记，当前 specs、归档和提交也由父级完成。这里的包、MCP 和模型均为受控消费，未执行真实 provider、远端 MCP、IAM 或断电验收。

## 2026-10-27：父子 conversation 委派

实现根 [conversation-delegation](../../openspec/specs/conversation-delegation/spec.md)，保持初始包版本 `0.1.0`。workflow/interactive 共用系统创建、观测、取消及 ask/send；Python 使用 ContextVar、独立 child Task/Event 和原存储锁。生命周期只控制直接子项；普通工具权限向下取交集，generation 在提示和提交路径双重限制。接收事实使用独立 inbox 记录，消费状态与内部消息同批保存；公开 interactive 消息保留 senderConversationId，child 历史和 delta 不进入主流。

新增 `tests/test_delegation.py` 15 项受控测试覆盖双模式并行、模型/工具许可均为一的无采样 IDLE、父运行中 send、child ask 等待中的父、深度 2 与最深层伪造创建、权限收紧、child 局部失败与取消、key/容量、close 后原身份和消息恢复、主历史隔离、ask 出生权限限制、内部来源与 submission usage、已终结目标 send 拒绝，ask 回答保存后授权 unknown 的显式恢复不重采样、特权 child 向受限 sibling 发送工具证据的拒绝，以及 ask 首次冻结计入发送方模型额度、额度耗尽不派发模型。full/hot 均拒绝 child 身份、代数、工具上限、期限和已消费 inbox 改写，拒绝后序号不变。

```sh
cd python
.venv/bin/python -m pytest -q tests/test_delegation.py
# 15 passed in 0.83s
.venv/bin/python -m pytest -q tests
# 384 passed in 11.09s
.venv/bin/python scripts/check-package.py
.venv/bin/python scripts/check-package.py --mcp
# 两条实际 sdist→wheel、源码外新 venv consumer 均通过
openspec validate --all --strict --no-interactive
# native-runtime 与既有两项未发布 change：3 passed
```

包消费日志为 `/tmp/solaris-python-delegation-package.log`、`/tmp/solaris-python-delegation-package-mcp.log`。两种 wheel consumer 均包含 `scripts/delegation-contract-runner.py` 的 workflow/interactive 场景，只通过公开定义、提交、ToolCall 回执与等待验证；两个 child 请求必须同时到达 gate 才继续，随后沿尚在运行的 ID 等待首次完成并汇总结果。两种模式均输出 children=2、childModelCalls=2、askCalls=1、observeStatuses=[completed,completed]、askAnswer=child summary、createVisibleAtLimit=false、parallel=true。默认安装未带 MCP；MCP consumer 使用可控客户端。这些是本地受控验证，不代表真实 provider、IAM、远端 MCP 或断电验收。

## 2026-10-27：模型身份/usage 与 conversation delegation 合并

在原目录合并 `b99968f` 与可恢复委派快照 `ef00e789`，保留共同基线 `e27bccc` 以来两组功能。冲突保留完整 selected key、wire、冻结 requestRef/owner/purpose/summaryFor、原 `@request` 引用、数值 1.0 语义、choices 先检查和 open→usage 双基础授权；ask 增加自己的冻结来源字段。自动合并出现的两组完全相同 `_base_read/usage` 方法仅保留一份。初次合并全量 385 项通过，新增两个双模式交互测试后最终为 387 项。

输入范围按原 submission 或主 turn 匹配；委派 child 不因独立 turn 漏计，未纳入输入仍为空。workflow/loop 的公开根调查 ref 包含持久监督后代，祖先判断使用一次查询的原 conversationId/turnId 映射及记忆结果，不用仅适用于当前活动父 turn 的执行 helper，不新增持久账本。ask 模型采用目标角色的目录 key，执行/计量归发送方；summaryFor 沿被服务请求归属。interactive 不开放调查 scope，猜 child 内部 key 在两模式均 404。

新测试先复现 interactive 回到初始安全点时合法 main 无 turn，child 期限校验先取 parent.turn 而使 rewind 报 corrupt-session；现仅在原父 turnId 仍匹配时比较期限。两种模式各产生 6 attempt/72 token，两个 selected key 共用同一 wire，ask 按 target key、sender 树计量；仓库回归验证旧快照、rewind、无目录冷开、当前正文撤权但基础读取允许，以及没有 attempt 的缺身份请求在 hot/full/独立完整冷行均 503。坏候选不增加 seq、不改字节；child summary 的投影进入父调查且不重复计数。

```sh
# 仓库根目录
PYTHONPATH="$PWD/python/src" python/.venv/bin/python -m pytest -q python/tests
# 387 passed in 10.40s
PYTHONPATH="$PWD/python/src" python/.venv/bin/python python/scripts/check-package.py
PYTHONPATH="$PWD/python/src" python/.venv/bin/python python/scripts/check-package.py --mcp
# 两条实际 sdist→wheel、源码外新 venv consumer 均通过
```

最终 runner 保留原 workflow/interactive 的并行创建、IDLE、ask 结果断言，并输出 usage 归一结果：每次 stream 报 input=7/output=3/cacheRead=2，worker 两个 child 加一次 ask 共 3 attempt，ask 10 token，全部尝试/输入缓存覆盖为 1、命中率为 2/7。实际公共根调查与输入统计一致；interactive 不伪造 investigationRef。关闭后以空 providers/channels 重开，禁止协议与凭证调用，完整 usage 一致且查询前后 main.jsonl 字节不变。两种模式也在两条安装 wheel consumer 中实际运行。

证据日志为 `/tmp/solaris-python-merged-delegation-pytest.log`、`/tmp/solaris-python-merged-delegation-package.log` 和 `/tmp/solaris-python-merged-delegation-package-mcp.log`；运行时 SHA256 清单为 `/tmp/solaris-python-merged-delegation-hashes.json`。本语言不提交或归档，父级协调三语言共同验收和提交。版本保持 `0.1.0`；上述模型、IAM 与 MCP 为受控验证，不代表真实外部服务或断电验收。

## 2026-10-27：conversation delegation 来源与提交授权

按根 `conversation-delegation` 合同补齐 Python 路径：创建时保存闭合历史中的普通工具/转述来源 `materialSources`，来源须落在 child 出生工具与模型工具交集中并通过当前读取授权；后续来源提取继承该冻结集合、展开 ask/inbox 的原始普通工具来源，并排除尚未闭合的 assistant/tool batch。执行 scope 中的读/执行授权只聚合当前 conversation 的 evidence 及其冻结/已消费来源；scope 外公开读取保持原边界。重放校验冻结该字段及其已闭合 call evidence。create/send/ask 在异步授权与来源检查完成后再次核对系统工具授权，拒绝时不提交 child、inbox 或 ask request。inbox 消费只使用授权前捕获的 pending 快照；局部停止为 subtree 内尚未完成的 answer/ask/summary request 保存 stop，已有 result 不覆盖。错误码统一为 `message-capacity` 与 `invalid-ask-output`。

新增受控回归覆盖 material 来源在冷重开后保留、send 来源授权等待后撤权不接纳 inbox、授权期间新 inbox 不越过本次消费快照、父私有证据不影响 child send/end、取消 request 在恢复后不再采样、活动 child 达到出生容量后恢复仍拒绝新建。两种 channel 的公开 audit runner 均验证窄 child 创建返回 `conversation-forbidden` 且没有窄 child 被采样。执行结果：

```sh
cd python
.venv/bin/python -m pytest -q tests/test_delegation.py
# 22 passed
.venv/bin/python -m pytest -q tests
# 393 passed
.venv/bin/python scripts/check-package.py
.venv/bin/python scripts/check-package.py --mcp
# 两种实际 sdist→wheel、源码外 consumer 均通过
```

父级 finish 等待 child terminal 提交和 child job 清理的门控回归通过；两类 package consumer 日志为 `/tmp/solaris-python-delegation-final-package.log` 与 `/tmp/solaris-python-delegation-final-package-mcp.log`。以上为本地受控模型与授权回调测试；未执行真实 provider、IAM、远端 MCP 或断电验收。

## 2026-10-29：tool budget 冷恢复断言

首次带 MCP extra 的源码外 wheel consumer 出现一次 `budgets.tool.coldStable=false`；同次观测中的终态仍是 `failed/tool-call-limit`，外部工具调用为零。原断言把完整 `InputView` 与恢复后的值比较，并用 protocol stream 回调次数代替持久 attempt 数。前者包含每次读取时的 session `commitSeq` 水位；后者可能漏掉已提交 attempt，因为取消可发生在 attempt 提交之后、stream 开始之前。这两个代理值都不适合作为冷恢复等价条件；这次失败没有证据指向运行时预算语义回归。

fixture 现比较去掉 `commitSeq` 后的完整输入业务投影，并比较 close 前、重开后的 `usage.totals.attempts`。无 sleep 或重试。

```sh
python/.venv/bin/python python/scripts/configuration-contract-runner.py
# budgets.tool: failed/tool-call-limit, externalCalls=0, coldStable=true
python/.venv/bin/python python/scripts/check-package.py
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl
python/.venv/bin/python python/scripts/check-package.py --mcp
# Installed wheel consumer passed: solaris_agent-0.1.0-py3-none-any.whl (with MCP extra)
```

两条包路径均由实际 sdist 构建 wheel，在源码外新 venv 安装并运行 consumer。此修正仅调整 cold stability fixture 的比较口径。

## 2026-10-29：结构化服务错误

新增受控用例覆盖 ServiceError 的可选 details、HTTP pre-accept 错误、接纳失败在 SSE/查询/冷读中的一致投影、工具回执与事实字段、停止优先级、日志写失败，以及 stop/terminal 与已闭合 ToolCall details 被同步改写、删除或事后补写时的拒绝。workflow 与 interactive delegation audit 均从公开 ProviderProtocol 回执观察到 `material-read`、来源工具 `query` 和 sourceCallRef；窄目标未被创建。

首轮全量回归发现新的 child turn 替换旧 terminal 时被误判为同一 terminal 修改。校验改为仅在 turn ID 相同的情况下保持 terminal 不变，恢复新 turn 原有生命周期；之后全量结果通过。

```sh
.venv/bin/python -m pytest -q tests
# 429 passed
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed (with MCP extra)
```

两种 consumer 都从实际 sdist 构建 wheel，在源码目录之外安装；consumer 公开导入 `ServiceError` 并读取 details。测试为本地可控模型、授权和存储故障；没有真实 provider 或远端 MCP 联调。

## 2026-10-29：操作系统卷独占锁

受控双进程用例验证同卷及 symlink 别名返回 `volume-already-open`/409 且不改变带半行的 Journal，独立目录可并行取得 owner；正常 close 与 SIGKILL 后均可重新取得锁并显式恢复/修复尾部。额外验证取得锁后初始化失败与 Journal close 出错仍释放 owner。锁文件在 close 后保留。

```sh
.venv/bin/python -m pytest -q tests/test_storage_ownership.py tests/test_async_storage.py
# 25 passed
.venv/bin/python -m pytest -q tests
# 431 passed
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed; child process conflict/close-reopen verified
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed (with MCP extra); child process lock verified
```

两种实际 sdist→wheel consumer 都从源码目录外安装，并用独立子进程验证第二 owner 被拒绝、owner close 后可重新打开。进程锁验证在同一 macOS 主机上执行，不涉及跨主机文件系统或分布式协调；未在其他 OS 实机执行 Windows msvcrt 分支。

## 2026-10-29：按 channel 实现身份与 session rebind

原生测试覆盖按 channel hash 的兼容性、只读 open 不恢复、缺失 channel、目标 hash/head 冲突、interactive 安全边界、workflow unsupported、并发执行拒绝、授权等待跨 rebind 后重验新 model，以及重绑后主 conversation 工具集合更新。授权 gate 期间关闭 session 的用例确认 rebind 返回 `session-closed`，不写入 binding、不恢复 ready。工具替换用例在 B 删除旧 tool 后，以旧 input binding 重读 A 的 tool source，在新 input 使用 B 的 tool；冷开后历史读取和 usage 不重放旧工具。另有一次性拒绝 `model/new` 对旧工具 source 的 read 授权用例，确认新模型没有派发。

```sh
.venv/bin/python -m pytest -q tests
# 441 passed
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed; public rebind and historical timeline flow verified
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed (with MCP extra)
```

两种 consumer 均从 sdist 生成 wheel，在源码外新建环境安装运行；版本维持 `0.1.0`。实现摘要改为每个已装配 channel 必填映射，旧单值参数不保留；`open_session()` 不恢复，只有显式 recover/resume 恢复执行。真实 provider 和远端 MCP 未参与本轮验证。

## 2026-10-29：session activity 与工具活动投影

activity 从当前 Journal/timeline view 派生，未增加活动账本；没有 activity observer 时 commit 不扫描投影。原生测试覆盖 interactive 父子 conversation、workflow 根 investigation 在主 job 下的 model/tool running 与完成、loop 只投影活动轮或最近完成轮、无轮为空、request 的 pending/running/completed、工具运行与完成的 `startedAt` 稳定性、`isError=true` 映射 failed、argsDigest 不含正文、interactive facts/value scope 与跨 conversation 拒绝、当前 read 撤权、冷开后无结果调用标记 unknown，以及 generation 直接 request 不合成 conversation。另覆盖无 turn 的冷开根 conversation 保持 idle。SSE 重连先给当前 snapshot；workflow 完成后的 `find_input(request_id).progress` 保留最终已提交进度。

```sh
.venv/bin/python -m pytest -q tests
# 449 passed
python scripts/check-activity-contract.py python
# Python activity snapshot, scoped SSE, tools, progress and cold reads passed
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed; tool startedAt/endedAt and activity verified
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed (with MCP extra; tool startedAt/endedAt verified)
```

两种 consumer 均从 sdist 生成 wheel，在源码目录外安装并用公开 `Session.activity()`、`Session.watch()`、工具派发时间和 `find_input().progress` 验证。loop 与 workflow 通过本地受控模型验证；没有真实 provider 联调。

## 2026-10-29：推理文本分块与响应读取

Chat Completions 测试覆盖同帧 `content` 先于 `reasoning_content`、跨帧相邻同类型合并、summary/signature/encrypted 元数据不投影、以及后续 assistant wire request 只回送 reasoning blocks。运行时测试覆盖自定义协议 text-only block 归一、typed reasoning delta 与最终 body 的一致 fallback、body+reasoning 共用 1 MiB 上限和超限清理。delegation 测试并行观测两个 child 的 reasoning/text 分片，并检查 ask 请求、conversation 身份和 main partial 隔离；compaction 测试检查 summary request 的当前预览身份以及 session close 清理。HTTP 测试覆盖完整结果、未接纳 404 与当前 read 撤权；共享 reasoning 合同覆盖 retry/cancel 丢弃、历史分支 rewind、冷开读取和 direct request。

```sh
.venv/bin/python -m pytest -q tests
# 453 passed
python ../scripts/check-reasoning-contract.py python
# Python: reasoning channels, attempt previews, accepted blocks and cold reads passed
.venv/bin/python scripts/check-package.py
# Installed wheel consumer passed; public Session.response() verified
.venv/bin/python scripts/check-package.py --mcp
# Installed wheel consumer passed (with MCP extra)
```

默认及 MCP consumer 均从 sdist 构建 wheel，在源码外安装并运行公开 API；版本保持 `0.1.0`。受控本地模型用于协议/SSE 验收，未连接真实 provider。
