# Rust：timeline 分支实现设计

状态：实现、共同验收与归档已完成。行为和 HTTP 见[根 spec](../../openspec/specs/timeline-branches/spec.md)，分支关系及父子闭包见[共同架构](../../docs/design/runtime/16-timeline-branches.md)。[add-timeline-history-index](../openspec/changes/archive/2026-10-27-add-timeline-history-index/proposal.md)保留原生决策，约束已合入当前 native-runtime；跨语言证据在[根 tasks](../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/tasks.md)。

## 类型与共享快照

公开 Session 方法使用 Rust 的参数 struct/enum 表达安全点、rewind 和普通输入/续行的互斥形式，serde 按共同 HTTP 字段映射。只对本增量必要的结构定类型，不顺带完成 core 全量记录类型化。

`journal::Records` 继续作为唯一已提交事实视图，复用 `Arc` 共享不可变值和候选写时复制。分支节点引用完整提交中的历史版本，current 与分支 metadata 在同一 JSONL 批次；不能把最新 BTreeMap 当成过去 A3 的状态，也不能为每个分支 clone 全部 JSON 正文。必要的历史序列索引放在原记录/历史解释层，与 Records 同边界派生发布，不另存一份 typed 业务事实或增加分支 actor。

`history.rs` 将线性消息前缀扩展为固定路径引用，冻结 payload 不能借 `Stored` 的 current 动态展开。共享前缀保留原消息 ID，新消息使用唯一身份。摘要源范围必须完全落在该路径，保留原文；校验旧请求时使用其原 history，不拿新分支较短 count 判损坏。

历史定位和上下文渲染分开：在同一 `Records` 及索引快照内固定完整状态，直接定位目标 conversation 的原始消息范围，再构造模型 `Vec`，不要求逐次遍历提交链。非消息提交保留在链上，摘要私有 history 不混入业务历史；摘要和停止说明是有来源的派生条目。原记录无需新增 `compressed` 布尔值或第二份持久消息链，`Value` 中的角色也不能替代外部输入身份。原始位置与渲染 `Vec` 下标不互换，可在局部通过明确参数/小类型区分，避免顺带重写全部存储类型。

`select_range/summary_payload` 绑定原始路径、conversation 和稳定消息边界。继续一个生效 compaction，`previous` 只保存来源；S2 使用 S1 与新增原文时覆盖范围仍是原始闭合前缀的扩展。渲染 `messages[offset..]` 依赖的线性布局须随路径寻址一起核对，不用摘要展开后的条目数推算下一范围。notes 锚定原始间隙，右边界和末尾在尾部输出一次；保留输入原文从原 entry 重建，不遍历旧摘要文本去重。

原始消息中的 turn/call 身份定位回执及附件，查找范围限于冻结路径与 conversation；不能使用 `BTreeMap` 的键顺序代表调用顺序，也不能仅按 provider tool-call ID 匹配。摘要采用与新 request、conversation 状态同批，源消息边界可以早于采用提交；旧 `Arc<Records>` 和冻结请求继续使用各自引用。采用未完成不发布新投影，缺失前驱或原消息属于损坏，不能借摘要跳过。

工具事实仍按原 submission、调查、turn 和 callRef 验证。新 workflow context 可读的祖先引用仅来自种子的闭合结果范围；同名稳定 key 仍创建或恢复新 submission 自己的调用，不能把祖先引用改成新 owner。

## 分块序列与读取成本

historyRef 映射到不可变分块序列 root；内部节点保存子树数量等派生信息，叶块保存原 entry 引用。用局部 enum/struct 和 `Arc` 共享节点即可，追加只复制末端路径及必要叶块，不 clone 整个历史 Vec 或 JSON。分叉复用目标版本 root。root 查找的映射成本按实际容器计算，不能把现有 `BTreeMap` 查找声称为 O(1)。无需新增通用持久化集合依赖或第二个索引文件。

索引由完整日志批次重建，候选随原 Journal 阻塞提交一起确认，旧 reader 持有原 `Arc` 版本；不通过内部可变共享叶块让新追加污染旧快照。原消息 root、采用摘要和 notes 版本分别固定，共享 root 不代表完整状态相同。区间迭代器只读取指定范围；稀疏计数/引用找到被压缩范围内的保留输入、说明及具体资源授权依据，不能先 `.collect()` 全部历史再 `.skip()`，也不能用摘要引文替代权限检查。

验证使用访问/分配计数区分消息索引、正文输出和原 Records 候选成本。固定 tail/page 在增加控制提交、空分支深度和无必需正文的压缩历史时不遍历完整链；保留输入、实际授权依赖增多允许相应增长。覆盖共享末叶 copy-on-write、同消息 root 不同采用状态、未来后缀聚合隔离、半写不发布及丢弃索引后重建。现有 BTreeMap 候选复制、完整校验与冷加载整体成本另列债务，不把索引路径 O(log M) 写成完整提交保证。

## 所有权与提交

复用 `Stored`、Tokio state mutex、`StateGuard::blocking` 与原 epoch/invocation。外部授权取得固定快照后再进提交边界，核对完整 `{branchId, head}`、目标点、操作回执和收尾；空分支 head 与祖先相同不能导致 CAS 漏检。

rewind 候选通过既有 Journal 校验和追加路径写入。`OwnedMutexGuard` 移入阻塞任务后，调用方丢弃 future 不撤销已发生的写入，也不能释放另一条写入路径；继续沿原 blocking 所有权协议发布/返回，close 通过同锁等事务。切换回执与当前标记同批，旧 `Arc<Records>` 快照依然代表旧读取边界。

当前分支必须无未终结输入、队列、worker 所属调用和待提交辅助工作。不能把 abort 一个 Tokio handle 等同于任意外部工具已结束。提交后更新原执行资格代际和 observer generation，清 partial；旧 branch/request/turn 回调不能写入冻结分支或新分支。取消也携带目标 branchId，防止授权等待期间切换目标。

workflow 初始 checkpoint 和父 save 的原提交负责生成安全点，包含已处理 child/request 的固定引用；finish candidate 不提供安全点。新 submission 引用旧 checkpoint 版本，但本次 revision/transition 额度从新执行起算；旧 revision 与旧 attempt 不变。初始解析与 initial 不重跑，advance 使用锁定种子和当前权限。

## 验证与资源

用受控 Future、Notify/屏障和文件故障注入验证阻塞写入中的 close、future 被丢弃、同 head 跨 branch 竞争、旧 Arc 快照、迟到回调和重开回执。共同脚本检查 HTTP/模型 payload/事实语义，不要求 Rust 日志字节与另两种语言相同。

历史用例覆盖一个提交零条/多条消息、两次滚动摘要、多个保留输入块、notes 在 from/内部/to/count、完整工具批次以及 A4/B4 复用 provider tool-call ID。检查从摘要覆盖内部和采用之后分叉的区别、采用写入中断恢复、旧 payload 不变、缺失原始引用拒绝和公开消息仍完整；不能用投影长度变短作为成功依据。

完成相关默认/MCP 测试和实际 crate 外部消费后，在 [development](development.md) 记录证据；最终验收后清理本项目 target，保留 Cargo.lock 与全局缓存。本轮验证的命令、实际数量和未覆盖范围见 [development](development.md)。

## 已实施 API 与格式

`Session::submit(request_id, content, InputOptions)` 是统一接纳入口。interactive/workflow 需要 `InputOptions.branch_id`；workflow 种子续行使用 `content = Value::Null` 和 `continuation = true`。原 requestId 优先返回原输入，其他新接纳在授权后、提交锁内复核 branch。`Session::cancel(CancelOptions)` 同样绑定 branch，精确 turn 的原终态回执保持可读取。

`Session::messages(HistoryOptions)`、`safe_points(SafePointsOptions)` 和 `rewind(RewindOptions)` 提供固定读取及控制。默认列表 50 项，允许 1–200。Session view 中的 `branch` 可反序列化为 `BranchHead`；rewind 要求调用方保存的整个分支/head，而非自动读取 current。SDK 回执的 `created` 用于选择 HTTP 201/200，HTTP 响应会去掉该内部交付标志。

```rust
let observed: solaris_agent::BranchHead =
    serde_json::from_value(session.view().await?["branch"].clone()).unwrap();
let receipt = session.submit("question-1", serde_json::json!("问题"),
    solaris_agent::InputOptions {
        branch_id: Some(observed.branch_id),
        ..Default::default()
    }).await?;
```

`timeline.rs` 的叶块最多 32 项，索引共享原 `Arc<Value>`。消息序列、完整提交路径与具体资源引用序列分别定位；原输入按 turn、调用按 `(turnId, providerCallId)`、conversation 按 history id 查找。主 conversation 每节点只固定必要元数据，旧正文通过 history id 与不可变共享前缀访问，没有每 head 整 BTreeMap 快照。

冷重放拒绝伪造 active-turn/未采用 child 安全点、修改不可变节点/回执、缺失前驱和跨安全点的 history-base。首次正式发布前仍为 0.1.0；旧版 interactive/workflow 日志缺少 timeline 元数据时返回 corrupt-session。保留旧数据卷离线，不进行隐式格式迁移。
