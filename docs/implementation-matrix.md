# 跨语言实施与验收

> **证据时效**：本页历史条目里引用的 `scripts/check-*-contract.py` 多数在 2026-11-10 重写后已不可运行（其夹具程序已归档）——那些数字是**当时的**运行记录。当前可运行的只有 [参考交付层检查](../scripts/check-http-contract.py)，且它是参考契约夹具、不是 SDK 验收门。分类见 [scripts/README.md](../scripts/README.md)。当前三语同形证据以各语言原生全量套件、参考层检查与独立审查为准。
>
> 历史条目中“已接入 CI”指当时的工作流；当前 CI 已在 2026-11-17 发布整理中按可执行入口重写，不再运行上述已退役检查。历史条目中的“首次正式发布前”指当时阶段；`0.1.0` 现为首个正式发布基线，发布状态与版本映射以[发布流程](release.md)为准。

## workflow 期限声明（2026-11-19，三语言已验收，已归档）

skynet B1 场景（AI 研判 45s SLA、宿主计时器不跨重启）暴露的"期限机器在、声明入口缺"：四类 channel 中 workflow 唯一无 `timeout_ms` 声明，输入记录恒无 `deadlineAt`，各门期限机器空转。三模型接纳裁定（grok-4.7 接纳、gpt-6.2-sol 有条件接纳、架构师接纳）后落地：[change](../openspec/changes/archive/2026-11-19-workflow-deadline-declaration/proposal.md)。行为：声明 `timeout_ms` 后接纳与显式续行各按**自己的接纳时刻**写 `deadlineAt`（续行重算是 timeline-branches 既有合同）；同输入 recover 沿用原期限不刷新；默认不声明行为不变（缺失即无期限，旧卷冷开兼容）；配置面以声明值为 ceiling 开放 `timeoutMs`（既有 bounds/ranged 链条结构性只收紧）；`timeoutMs` 与 loop 一致不入实现哈希。根 workflow-channel spec 已增「workflow 期限声明」Requirement；`workflow-channel` 与 `session-configuration` schema 随 0.2.0 升 `0.2.0`（发布评审 gpt-6.2-sol 依版本合同"共同结构或语义变化 SHALL 升版"提出，架构师确认并翻转此前"维持 0.1.0"的初步裁定）。随下次正式发布统一 `0.2.0`。

验收（Tier 2 + 强制恢复/停止竞争场景，时钟注入、真实接纳/advance/recover 入口，设计验证计划 1–8 三语言全覆盖：声明写入+live expire、缺省回归、崩溃跨期限 recover 收尾零派发不刷新、blocked 到期/未到期、过期父流程续行新窗口、配置面只收紧与未声明拒绝、停止优先序、旧卷冷开）：Rust 定向 9 项 + 全量 exit 0（含上一 change 写回复核）；TypeScript 全量 **2678/2678**；Python 全量 **1694 passed/1822 subtests**。TS/Python 配置面键集合同原本就含 `timeoutMs`（ceiling 派生自声明，零配置面代码改动），Rust `limits()` 补齐同形分支。Rust coder 曾以 `git checkout -- rust` 误清未提交的 request 同 key 改动后逐行写回，经与原验收版本 diff 复核一致且测试通过；其 crate 级 fmt 产生的 import 重排 churn 随必要机械改动（测试夹具补 `timeout_ms: None`）保留。skynet 侧以 `legacy_volume.rs`（v0.1.0 形态=无该字段）与 `sdk_gap_drift.rs`（B1 不越界 rebind/哈希）作升级双向护栏。受控验证不代表外部 provider 联调。

## 直接请求同 key 在途唯一（2026-11-18，三语言已验收，已归档）

skynet 场景研判（多模型并行 `request`）暴露的幂等竞态：稳定 key 缓存只在采样完成时与成功 attempt 同批提交，在途期间缓存缺失，三语言 `request()` 均无同 key 在途防护——同 advance 内并发重复 key 会双派发双计费、后提交者静默覆盖前者缓存。三模型交叉审查（架构师 + grok-4.7 + gpt-6.1-sol）一致裁定修复：[change](../openspec/changes/archive/2026-11-18-unique-direct-request-key/proposal.md)。行为：第二条同 key 在途调用在配置解析、缓存查找与第二次外部动作之前以 `invalid-workflow-call` 拒绝，零外部动作；在途集合独立于调查集合，不阻塞 `save`/`finish`（S7 决定保留），不进持久记录。根 workflow-channel spec 已新增 Requirement；`workflow-channel` schema 随 0.2.0 发布升 `0.2.0`（本项与同期 workflow 期限声明的合同变化由同一 schema 版本覆盖，升版裁定记录见期限声明条目）。下次正式发布三语言包统一 `0.2.0`。

验收（Tier 2，真实 advance 入口 + 红→绿回归证明，三语言均含同 key 拒绝/在途期间 save/不同 key 重叠/零冻结记录四场景）：Python 全量 **1685 passed/1809 subtests**；TypeScript 定向 14 文件 205/205、全量复跑 **2670/2670**（首轮 1 项 interactive deadline 满载偶发超时，复跑与单文件均通过，与本改动无调用交集）；Rust 全量 **1476 passed/0 failed**（外溢格式改动已还原后定向 3/3 复验）。三语言模块 README 与两处"类型签名不可见"文档微修——[rust `ValidateOutput` 参数顺序](../rust/src/definitions/workflow_channel.rs)（`(output, state)` 位置歧义）与三语言 advance 检查点语义（`state` 仅 initial 写入、`save` 追加 `saved["n"]` 不更新 `state`，Rust `Advance` 别名/`save` 方法、TS `WorkflowProgress`、Python `define_workflow_channel`，均为 skynet 实测发现的宿主坑）——已同步。openspec 严格校验通过后归档。受控验证不代表外部 provider 联调。

## 冷开投影修复与 T6 派生索引（2026-11-13→16，三语言已验收，已提交）

[11-13 事故](../reviews/loop-inputs-projection-wedge-2026-11-13.md)（macro-observatory loop 输入投影 O(N²·S) 楔死）后分两层收口。**热路径（T1–T5，已先行提交）**：三语言 journal 读索引、TS loop 出生序号、listInputs 记忆化、sharedSnapshot、safePoints 归属表——真实 23MB journal 冷开+整页 151,587.7→133.7ms、热读 ~2ms（证据见[交接](../handoff/loop-inputs-projection-fix-2026-11-13.md)）。**冷开层（T6，本轮三语言落地）**：[片 0 测量协议](../reviews/t6-cold-open-probe-results-2026-11-16.md)以预写门判定触发（合并 E1 p95=272.3ms>250ms，2B 冷开 95.4% 在 dense 重放；N1 与字符串门未中，流式重放与正文校验时机根句子不由本轮建立）；随后按[双路指南合成](../reviews/t6-dual-review-synthesis-2026-11-14.md)实施为各语言语言内 change `journal-publication`（TS 片 3/4/5 + Python/Rust 镜像 + 驻留收窄）：写侧发布派生索引（内容寻址生成文件+manifest 绑四样，canonical→index→manifest 顺序，1MiB/128 批推进，rewind 同代强制发布，删除清理 `.index/`）；loop/generation 冷开在 manifest 完整分类通过时按需物化已发布前缀（行摘要+值摘要对账，失配整体回退 dense），未发布尾部恒 dense，interactive/workflow 恒 dense。实测：TS 真实 journal 冷开 E1 B 140.7→**12.4ms**、2B(46MB) 270.2→**16.6ms**；Rust ≥1k 批 hydrate 41ms vs dense 207ms；Python/TS 驻留断言打开期已闭合正文读取 0 字节（Python 含 child 记录会话经收窄后成立）。崩溃验收含 manifest rename 两侧真实 SIGKILL（三语言）。[04-storage](../design/runtime/04-storage.md) §4.1 已补授权性边界（派生读索引≠通用执行 sidecar）。测试基线：**TS 分组 2660、Python 1682、Rust 1473 全绿**（时序脆弱的 deadline 断言已改为不变量断言）。

**transport 归因诊断（ori5 R10 瞬断，双路研判立项）**：[sol](../reviews/ori5-transport-defects-analysis-sol-2026-11-16.md)/[grok](../reviews/ori5-transport-defects-analysis-grok-2026-11-16.md) 独立分析一致——transport 四路（实为七路出口）归并同码的归因缺口立项为三语言语言内 change `transport-attribution-diagnostics`：七类封闭来源枚举、默认 stderr 单行有界事件（≤256B）、不导出包根/crate 根（公开入口须根合同+三语言一致）、attempt 形状与 secrets 边界零变化；`retryable` 轮内重试不立项（合同明文取舍），macro-observatory 宿主侧按裁决 A 落地失败轮告警（`retryable` 经同 requestId 幂等 `submit+wait` 读公开分类；补偿提交因 loop `input-limit` 409 不可行，另起 generation 留作业务需要时的升级路径）。审计收口：factRead `mapKey`「同尺寸改写」隐患**证伪**（论证入模块注释并以生产路径钉子测试固定）；N2 残留实测线性（B/2B 单页 2.57→5.18ms，`snapshot({seqs})` 克隆占 52–54%）。相关实现与记录已提交（功能提交 `48d052a`、`d4620de`、`cf10b2b`、`faafb7f`、`4d7b45b`、`0326517`，记录提交 `6ec62d6`、`4eb2149`）；版本进入 `0.1.0` 首个正式发布基线。


## F12 权限完整化（2026-11-09，已验收）

三语言授权面只读盘点与 [design-f12-auth.md](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f12-auth.md) 定稿后交付。动作词汇表 `{create, submit, read, execute, cancel, rewind}` 已登记根 session-service「可信归属与当前授权」（sol 架构审视 B1）。新 ID 接纳四入口（普通 submit/steer、continuation 新 ID、忙时 interrupt_and_send 新输入）共用 `submit` 三态门——拒绝零接纳零停止、多错误输入固化为「格式→授权→业务」、replay 保持 `read`、interrupt 空闲退化双记 submit（B2 旁路全部关闭）；`whenIdle` 入口 read 三态零写入；`recover` 三段式：优先序 1-3 的已保存决定收尾在任何裁决下执行，`execute` 门只裁决续行，拒绝/不明零续行且中断保持待再次调用（B3）；模型派发前对同一冻结 History 复核一次材料当前读取权，拒绝沿既有失败路径、不明落 blocked、provider 零调用、压缩轮恰一次窗口（B4）。Python 先行（test_auth_surface 10 项＋test_dispatch_material_window 5 项）后 TS/Rust 由 coder 镜像（auth-surface 15 项／auth_surface 14 项，Rust 补齐 steer 门）。F11 遗留的 Python ActivityWatch 材料计数整组归零同步修复（sol 非阻断）。三语言全量父代亲跑 **Python 1159/0、TS 2096/2096、Rust 1050/0**；交叉独立 review×3 携 sol 关闭清单零阻断；源码外实际分发消费与独立提交见 F12 台账。受控验证不代表外部 IAM 联调；包与共同 schema 版本保持 0.1.0。



S5／S7 已独立提交。三语言已完成公开 usage、activity、工具事实页与完整值分片、单项 InputView 与固定输入列表、initial／save 业务进度，以及原请求预算冻结和公开 context 数值读取。各项均有父代定向验收与独立复核；原工具来源和 contentVersion 随初始化原批保存，冷开不借当前注册表或部署目录补写。具体测试与审查证据保留在[当前 tasks](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)。

原工具来源与 contentVersion 已在三语言初始化同批保存，冷开不以当前注册表或新部署版本改写。三语言公开工具事实页、完整值分片和单项 InputView 查询均已完成父代验收及 GLM 独立复核，范围内无待修问题。Journal 原版本读取与纯 InputView 已验收；三语言固定列表均通过父代和 GLM 独立复核，Rust 含真实同 key 恢复后旧 cursor 仍沿原材料读取的回归。三语言 initial 业务投影已原批保存，Python／TS 显式 save 也已完成父代验收；Python85项／108子例、TS build＋135项、Rust initial／停止竞态14项通过。Py/TS 进度独立复核已通过，Rust save 也完成父代45项验收及独立21项进度复核。原请求预算冻结写侧与公开 context 数值读取三语言均已验收，跨语言独立预算复核已收口；TS 非法 scope 在关闭前返回400并保持零授权问询，父代与独立 build＋18项均通过。三语言 request/attempt 正文 codec 已验收：TS build＋96项、Rust43项，Python 来源冻结40项／32子例与原响应采用组合196项／261子例通过；Python 原响应采用链独立37项／140子例通过，唯一取消旧断言已同步并经父代和原 reviewer 的22项／7子例复核关闭。三语言 ordered blocks 已验收，TS build＋81项、Rust29项；Python ask 来源冻结76项／65子例通过，完整响应纯投影66项／74子例通过。三语言 Session 原响应采用链均已完成父代及独立验收；Rust finishedAt／close 先行的普通采用缺口由四例先红后绿复现，父代27项、独立12项通过。其后 generation 终态时钟／输出回调关闭窗口已另修最终提交门，严格同步原 request 两版本夹具后父代40项、独立28项通过，已采用正文与计量保持，关闭先行零业务终态发布。Python 受控 response reader 及原材料恢复独立审查通过；显式 assistant 消息、round 身份交接、工具声明与调查纠正生产者已验收，冻结历史引用及三个旧物理断言同步后父代77项／230子例通过，引用链独立33项／142子例及六个对抗探针通过；扩展审查发现的五个读取夹具前置拒写冲突已单独修订，父代42项／175子例验证写侧拒绝与读侧原错误优先均保留。TS 完整响应纯投影及 context／usage 损坏夹具组合 build49项通过，execution、ask、child 来源冻结分别 build44项、29项与35项通过；Rust History 坐标交接和 execution 原 answer／summary／replacement 写侧已验收，父代33项通过，child／ask 写侧分别经父代56项、37项通过；完整响应纯投影父代26项通过。Python主turn引用codec父代44项／234子例通过，普通回答与单份摘要材料生产链也已通过父代及独立组合验收。公开response已在Python和TS接线，TS父代build＋162项与独立build＋82项均通过，报告证据归属更正已收口；Python plain与context单份材料修复及两处夹具同步后，父代16文件197项／348子例、独立89项／89子例通过，保原6000窗口与真实replacement引用。TS assistant 消息 codec 父代 build＋275项及独立268项／一个探针通过；TS 摘要单份正文父代 build＋139项、Rust 纯规则及实际 reader 组合98项通过，尚不代表受控历史 fixture 的 producer 已接线。Python plain／终态 codec／摘要链独立89项／89子例通过，旧 native spec blocks 禁令已同步。Rust reader／facts／value 联合46项、预算冷损坏夹具与 context 组合13项通过。其余正文生产引用已全部接线并通过父代及独立验收；watch（活动／工具 metadata／input 状态与消息）与真实内容预览（delta 流／partials／保留窗口／逐项材料授权）已在三语言互相镜像交付，各增量经父代定向验证与跨语言交叉独立复核（零阻断）。F11 门禁已完成：三语言静机全量 Python 1143/0、TS 2081/2081、Rust --no-fail-fast 1036/0（含 SERIAL 锁中毒修复）；源码外 0.1.0 wheel/tarball/crate 隔离构建后仅经公开入口消费 watch 全面，冷重开零派发，622 个文件 SHA 零差异（证据 /tmp/solaris-f11-consumers.hvsCD7/）；跨语言已知差异（主 conversationId 形态、close-vs-scope 报错顺序、TS 历史投影不携 responseRef）已在台账记录。F11 以独立提交保存，F12 依序在后。

TS 摘要单份材料、冻结历史完整身份和嵌套 assistant 引用已通过父代最终 build＋398 项集成与 GLM 独立 build＋91 项复核；实际 adapter fake-fetch 验证 metadata 不入 wire、E 不变，受控 Journal 验证300KB响应单附件及冷重放。Rust 原消息 codec 先通过父代52项；context／nested 接通后父代 storage46项、摘要／metadata／response 联合23项及 cargo check --tests 通过，实际 HTTP wire/E 与冷开损坏拒绝边界已验收，TS 工具声明的实际已采用 ref、完整正文进入下一冻结请求／wire 和冷读，已通过父代 build＋111 项及独立 build＋23 项，300KB 单附件和当前 model／producer read 均有真实入口证据。Python metadata 的 boolean/number 身份窄修也经父代19项／129子例、独立4项／6子例通过。Rust codec/context 独立 storage46项通过，实际工具接通后旧受控 seed 不一致已单独修订，独立 metadata3项重新通过；Rust 工具生产者已通过父代联合111项、独立9项，metadata seed 和摘要 seed 也在实际工具引用接通后复验通过，当前所有测试调用点 cargo check --tests 通过。直接 request 缓存已明确 checkpoint 当前 inputRef 与精确 continuation head 同 key 继承合同，Python 归属 metadata 父代89项／117子例、TS 父代 build＋218项及Rust pure／实际入口75项通过；Python 显式缓存 codec 与7个相邻套件58项／340子例通过，TS codec与当前归属组合build＋458项通过。Python真实direct ref生产与三个旧逻辑／物理缓存断言同步后，父代69项／153子例通过；metadata→codec→生产者整链独立26项／121子例及2个补充探针已复核通过。Rust codec父代storage56项通过，TS真实生产及归属／非正文cap旧fixture同步后，父代六目标123项全绿，独立整链136项＋4个direct故障与2个组合探针通过且已接受；Rust真实生产和旧归属/direct/采用夹具同步后，父代当前源码六target52项与独立27项全过，已验收实际缓存组合链。TS workflow／loop纠正消息已通过父代build＋123项，保原两消息批与无引用运行时反馈；主普通回答／terminal引用生产已通过父代build＋113项与独立33项和1个真实promotion重入探针。三语言direct cache链均已验收；Rust普通回答／纠正／terminal、TS child纠正已全部接线，完整watch／预览增量亦已三语言交付并通过门禁（全量、源码外消费与交叉复核见上）；F11 已随独立提交收口。

Rust主普通回答现已完成actual result/ref→原Session完成门→assistant/turn显式引用→下一冻结wire/冷读整链验收：两个旧物理／上限夹具同步后，父代42项组合与独立main10＋terminal9通过，保原两批queue promotion；Unicode专项正文实际为450000 UTF-8 bytes。Rust调查／child缺end纠正随后通过父代31项组合与独立12项，actual采用ref/完整blocks入原两消息批，反馈无引用，350000 UTF-8 bytes单artifact及cold／next wire有定向证据；采用后停止窗口仍以最终资格／state锁裁决论证，未冒称新测试覆盖。TS child纠正链及已采用后同步停止的最终门已通过父代92项、独立31项和public探针红绿对照；旧无来源冷开夹具随后5项通过。TS活动观察两处独立finding已分别修复：query规范化在注册前完成，已抛出的普通失败不再留给未来next。父代最终58项、独立25项及原两public探针修后对照通过，已接受session/conversation活动观察。TS工具metadata纯cursor随后通过父代79项，Session整组交付仍在实施；input/message/preview分别推进。

Python已接session/conversation已提交snapshot/activity观察，保原seq/runtime、32项含initial与inflight预算、逐项双metadata read与close/aclose退出；父代8套件127项／186子例、独立47项／59子例及2探针12子例通过，已接受此单项。工具metadata随后接入同一观察，父代六目标99项／164子例、独立46项／116子例及工具组中途溢出探针通过，空组／末项立即释放整条通知预算。原input状态观察随后通过父代43项／71子例和独立15项及公开材料预算反例修后对照：snapshot／已提交progress／同seq result复用原输入capture，内部cache不造进度，blocked不关流；多callRef共享artifact只保一份raw和一份decoded，材料预算finding已关闭。当前partials显式为空，input消息与真实delta预览仍是后续增量；Rust child关闭句柄take后未join的实际资源后果已用public主/flow探针确认，现迟到采用守卫有效，局部修复现保留原slot供existing cleanup在单100ms总窗锁外并发join；父代亲读与独立fresh target公开6项＋private1项通过，已验收。超界同步回调可晚退，仍由原closing/invocation/Journal门拒绝迟到采用；未扩大为全部cancel/whenIdle证明。

## S7 同阶段并行调查（2026-11-06，已验收）

S5 已提交 `68c71e6`。S7 将宿主原生异步组合不同稳定 key 的调查纳入[共同合同与设计](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s7-investigations.md)：各项独立对话、turn、冻结请求和额度，Session 从最新 checkpoint 按 key 串行合并。Context 保证同 key 在途唯一及最终阶段门，退出先撤销原 invocation，再有限回收；直接请求、摘要、工具与创建链后代不能借后续阶段恢复旧资格。全部原 pending attempt 按冻结 owner 与权威身份结算，root／loop／continuation 恢复不刷新额度。

最终全量为 **Python648项／573子例、TypeScript647项、Rust583项（228单元+355集成）**。实际wheel、tarball、crate源码外消费均通过双调查重叠、逆序完成、重复key及提前阶段提交拒绝、cold零派发；101个Python、172个TS运行／声明／提示资产与107个Rust源码文件逐字匹配冻结候选。根12项spec、三语言各1项spec、change及diff检查通过。

独立Luna静态审查与父代复核关闭了Rust混键停止／额度解释、TS撤销批大参数引用及Python child提交前登记缺口；修正均经定向和最终全量，并限定复核范围，不声称全库独立运行验证。证据、产物hash、首轮失败及测试预期同步依据见[tasks](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)。包与schema仍0.1.0，未正式发布，受控协议与本地分发消费不替代外部provider／MCP联调。

## S5 steer/inject（2026-11-06，已验收）

外部steer沿原submit接纳为未绑定next-step，在完整工具批后及最终候选提交前纳入原turn，共享结果、原额度及只收紧的期限；未claim项在失败/取消同批退回next-turn，不随普通followUp的discard丢弃。Session仍是唯一Journal、状态和驱动所有者。[合同与模块责任](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s5-steer.md)及[逐项证据](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)已同步。

父代最终全量 **Python595项／516子例、TypeScript550项、Rust544项（223单元+321集成）**。实际wheel/tarball/crate在源码外公开入口验证共享turn、取消后fallback新turn及cold零派发；96个Python、83个TS、105个Rust运行文件与产物逐字匹配。根12项spec、三语言各1项spec、change与空白检查通过。首轮Python全量发现的无steer end拆批已修复，原timeline断言保留并复验；GLM-5.3-Flash与GPT-6 Luna分别静态检查终态容量及TS/Rust完成竞争，父代复核接受。测试与本地分发消费不代替外部provider/MCP联调，包/schema仍0.1.0。S5单独提交后继续S7；演示文档、临时构建目录和S7设计不纳入S5提交。

## S6 有界普通工具批并行（2026-11-05，已验收）

interactive、workflow、loop 的宿主 `limits.maxConcurrentTools`（Rust `max_concurrent_tools`）缺省1，随原session固定；显式大于1时连续普通声明按固定组重叠外部等待，系统工具为串行边界，prepared与派发事实先持久、回执按模型原序保存。[设计](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s6-tools.md)定义授权未知、原额度期限、停止及false/true恢复责任，三语言运行与真实入口均已实现。

最终全量为 **Python554项／512子例、TypeScript518项、Rust521项（223单元+298集成）**。实际wheel/tarball/crate均在源码外通过公开入口验证五工具N2、固定分组、倒序完成仍原序回执和cold零重派发；归档运行文件逐字匹配最终候选，hash与日志见[当前tasks](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)。根12项spec、三语言各1项spec、change和diff空白检查通过；整体、包及schema仍0.1.0，未正式发布。

独立审查揭示并关闭三类恢复组合缺口：原wait之后false尾项漏配对/乱序，Rust及Python snapshot observe误续等，以及TS原有恢复/child额度重置。均有真实入口红→绿与原审查者限定复核；后续全量与产物已重建，首轮551/515/519仅保留历史证据。本轮使用受控protocol与真实Journal，未宣称外部模型/MCP联调；当时 release 脚本缺失 `python/uv.lock` 的环境边界已在 0.1.0 发布整理中补齐。S6 验收时 S5/S7 尚未实施；当前进度见上方阶段记录，S0.9 原型仍是独立研究结果。

## S0.9 并行收益实测（2026-11-05，已验收）

当前仅做Python可丢弃原型，不改三语言SDK的公开合同或执行实现。W48次多调查顺序/宿主gather对照、T66次串行/隔离工具批并发对照已实跑，父代核原始数据及Journal，114次冷开重放均无新增model/fetch；单并发、放大延迟、T倒序完成回执及两条在途取消控制已覆盖。Qwen独立核源码隔离、原始数据、统计、回执和文稿，无阻断，父代复核接受；审查未独立复跑矩阵。性能数据、首次失败输出与后续边界见[实测记录](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s09-performance.md)。S0.9验收时S5/S6/S7尚未实施；随后先完成S6，再继续S5/S7，当前交付与验收见上方阶段记录。

## S4 闭合 step 与阻塞压缩（2026-11-05，已验收）

三语言 records 从同一固定快照与物理首插序派生闭合 step，无持久 StepRecord；context 只消费物理结束位置并处理稀疏范围、近期原文预算与滚动单块投影。interactive 主轮、workflow 调查和 loop 调查已接通阻塞摘要，同一running turn里的早先工具轮可被压缩；公开历史与旧冻结请求保留原文，ask来源按原准备提交上界恢复并复核当前read权。

父代阶段全量：**Python 518 passed / 497 subtests，TypeScript 490 passed，Rust 496 passed（222单元+274集成）**。三个实际0.1.0产物wheel/tarball/crate均在源码外通过公开workflow/loop消费：每路径3次工具、5次模型派发（含一次无工具摘要），冷重开旧ID均**0次派发**，关键产物内容与候选逐字一致。根spec12/12、语言spec各1/1；Opus、Qwen、DeepSeek分别核对共同核心/TS、Rust、Python，父代复核并接受，静态覆盖与受控协议限制另记。

审查期间修复了Python close迟到摘要继续采用、两次summary attempt同键覆盖费用，以及TS采用前缺currentexecute复查；均有旧红/新绿的真实入口回归，修后重跑全量和实际分发消费。Rust短墙钟期限夹具已改现Clock确定推进，原deadline与成功摘要费用保留。Rust公开LoopChannel仍无delegation配置，内部线性loop ask测试不扩大公开能力。**中断摘要恢复续做、endpoint超限压缩、配置化headroom/keepRecent、手动压缩和child自身触发尚未交付**。准确验收、剩余合同与证据见[当前tasks](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)与[接线设计](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s4-closure.md)。

## Python 取消事务职责拆分（2026-11-05，已验收）

D-a 第一增量已按[职责设计](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-session-boundaries.md)将取消与组合打断的事务协调迁入 `session/stop.py`，`Session` 继续唯一持有状态、Journal、驱动、恢复与关闭。`session.py` 从1135行降至812行；11个迁出方法体及53个留守方法经迁移前dirty快照AST对照保持等价，公开签名与固定宽限注入位置不变。没有新增状态、兼容路径或防护。

父代 Python 全量 **480 passed / 487 subtests**；实际0.1.0 wheel在源码外独立venv通过精确取消、preserve推进、满队列discard打断、当前授权、停稳与冷重开，冷恢复 **0次派发**。Opus、DeepSeek、Qwen分别独立审查结构、授权事务、生命周期，父代复核后接受，无阻塞。模块README与语言spec已同步；具体命令、审查限制及本机证据位置见[当前tasks](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)。本次仅为Python内部职责迁移，未将其记为三语言新行为或S4压缩执行链完成。

## S3 后接纳缺口收敛（2026-11-04，已验收）

Python 非字符串 requestId 已在接纳身份所有者统一处理：list/dict 不再在幂等查找泄漏 TypeError，有效旧 ID 的当前 read、组合入口 cancel→read 和新参数校验顺序保持。三语言 Journal 已移除内部键的128字符截断，公开 requestId 仍为1–128，字符规则和整行1MiB上限保持。实际普通接纳、组合停止、workflow续行、固定快照及冷重试已完成定向验证：父代 Python19项/189子断言、TS17项、Rust11项公开回归+12项Journal；独立 DeepSeek/Python 与 Qwen/Rust 已复核范围内通过。

TypeScript 的 maxQueuedInputs 声明与候选队列容量判断已补齐；父代build+相关28/28通过。容量只从原queue与本批input修订派生，不增加计数器或持久状态；preserve满队列拒绝零停止，discard释放来自同批实际事实。阶段全量：Python **480 passed / 487 subtests**、TypeScript **426 passed**、Rust **445 passed**；根spec12/12及语言spec各1/1已检查。源码外实际wheel/tarball/.crate公开身份链、三模型主范围及operationId增量审查均通过，父代已核验，接纳缺口阶段完成。证据与打包范围观察见[当前tasks顶部](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)和[开发文档](development.md)。

operationId 已按用户选择统一与requestId同形的1–128字符及invalid-request-id/400；内部前缀不缩短范围。D-a第一增量的Python取消事务职责拆分已另行验收，见本页顶部；接纳阶段与结构重组各保留自身证据。

## 重写批 S 系列（2026-11-04）

[rewrite-native-sdks](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md) S0 契约对齐与欠账修复批 12 项、S1 turn 级取消与停稳等待、S2 `scope`/`queue` 与事务化打断并发送均已交付。S2 的 preserve 决定跨重启生效，含队首晋升后中断的恢复路径。随后登记项收敛批已完成：Python/Rust 过期队首直接 `discarded/deadline` 且不建 turn；Rust 定时接纳与取消/关闭使用同一最终提交锁；三语言补点名取消后的双输入 FIFO、原期限及真实 Journal 超限拒绝回归。**TS E3 经审计未发现合法路径可达故障，生产排序保持原状**；先前把镜像抛错注入推广为三语言缺陷的判断已撤回。

本批经 **claude-opus-4-8 / qwen3.8-flash / deepseek-v4.1-flash** 分别独立检查 Rust、共同合同、Python/TS，父代复核后接受。Python 总览遗漏的期限限定已补，无阻塞代码发现。验证：父代 Python 全量 **425 passed / 257 subtests**、TypeScript `npm test` **366 passed**；Rust coder 全量检查 **392 passed**，随后新增一项纯测试，父代合跑本批四个 target **8/8 passed**（当前测试合计 393，不宣称父代重跑全量）；根 spec **12/12**。TypeScript 需 Node ≥24（见 [AGENTS.md](../AGENTS.md)）。

该收敛批结束时尚未交付：loop 专用停止回执、未首次提交时持久停止及缺执行实现的控制面载入；TS 容量、D-a session 拆分、S5 steer 运行时。后续变化见本页顶部，保留本段当时边界。steer 与内部 send 的适用范围已澄清，二者不构成合同冲突。

S2 检查点已提交为 `6e0387c`。**S3 已完成三语言实现与阶段验收**，当前裁决见 [接线设计](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md)：三语言物理版本快照、真实业务同批 node/head 与合格 point、分支消息及模型上下文的主链、安全点固定分页均已有定向验收。消息公开游标改为固定 session/branch/head/until 的不透明字符串，首次正式发布仍为 0.1.0。

Python 显式续行及相关63项/2子断言、材料执行隔离及相关50项/7子断言、分支取消33项/2子断言、组合打断29项/5子断言已验收；缓存候选当前授权33项/2子断言、普通接纳重入27项/7子断言通过。Rust 续行、History 与材料闭包由父代合跑13项通过，组合打断及相关21项通过，rewind 目标授权与 History/续行由父代独立合跑15项通过。TS 普通接纳71项、共享投递31项、显式续行及相关66项、取消及相关36项通过；材料隔离与 History/原归属由父代合跑12项，工具/恢复24项通过，本地收尾隔离16项通过。详细定向证据保留在 [S3 tasks](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)。

三语言组合打断、当前分支摘要、rewind 目标材料授权及同 ID 授权重入均已接入并完成定向验收；timeline 与冷恢复夹具已按真实根链、原 branch 归属和忙时历史查询语义适配。父代阶段全量：Python **469 passed / 273 subtests**、TypeScript **411 passed**、Rust **437 passed**。三种实际分发产物（wheel、npm tarball、crate）均在源码目录之外通过公开 continuation、空新分支视图、旧 ID 与冷重开消费；根 spec **12/12**，三个语言 spec 各 **1/1**。DeepSeek/Python、Qwen/Rust、Opus/TypeScript 与共享边界的独立结论均由父代核验接受，**S3 跨语言验收完成**。Rust 重复游标 codec 已收敛并完成全量和重新打包消费；TS 两处文档仍将已接线能力写成缺口的旧说明已纠正。Opus 前三次因 529/502 未交付的尝试不计作通过，本次以实际完整结果接受。独立审查的静态覆盖限制和另行登记的既有输入校验问题见 S3 tasks。以上证据为本机受控测试与分发消费，不代表生产 provider/IAM 或断电验证。当时Rust/TS的F10-2压缩执行链仍为独立缺口，后续S4交付见本页顶部。

## SDK P1 整改实现 待验证（2026-11-02）

[repair-sdk-ownership-boundaries](../openspec/changes/archive/2026-11-14-repair-sdk-ownership-boundaries/proposal.md) 已写入三语言协议停止事实、rebind 前缀及原输入归属修复，收拢现有配置/记录/history 模块；Python/TS 收窄全局加载锁，Python 另修共享 resume 登记与 MCP 初始化取消。TS/Python 补保留回答的原绑定材料来源，Rust 同类路径经源码核对保持。

用户要求本轮暂不测试。已做源码对抗复核、Python/Rust 语法解析、TS noEmit 类型检查及静态差异检查，未执行测试、探针、共同合同或分发消费，**不登记为已验收、不归档**。既有协议测试有 stop/legacy 的旧行为断言待调整；验证矩阵见 change tasks。Rust BoundTool 跨 timeout/abort 的关闭所有权及其他 P2 仍未修复。

## 当前审查状态（2026-10-30）

已确认的初审 **R01–R06** 和追审 **F01–F02** 共 **8项缺陷均已修复**，运行实现包含在 `1f261f3`。原先顶部“6项待修复／本轮生产代码未修改”是初审快照，修复后漏更新，已撤下；下文按日期保留历史实施记录，当前状态以本表为准。

| 编号 | 缺陷与当前修复 | 直接回归入口 |
|---|---|---|
| R01 · P1 | Rust恢复/删除竞争：扫描固定原初始化对象，删除后不重建空Journal，不进入未初始化resume；二次冷恢复正常 | [Rust删除/恢复](../rust/tests/session_metadata_deletion.rs)、[原对象身份](../rust/tests/recovery_snapshot_consumer.rs) |
| R02 · P1 | 大正文：canonical响应由原请求引用，历史/终态/快照不重复正文；1MiB Journal上限和原wire上限保持 | [TS正文](../typescript/test/interactive.test.ts)、[Python存储](../python/tests/test_response_storage.py)、[Rust正文](../rust/tests/runtime.rs)、[三语言HTTP/SSE](../scripts/check-large-response-contract.py) |
| R03 · P1 | interactive child事实：按child自己的turn读取，并核对其原输入和有效树归属 | [TS](../typescript/test/delegation-audit.test.ts)、[Python](../python/tests/test_delegation.py)、[Rust](../rust/tests/delegation.rs) |
| R04 · P2 | 删除旧句柄：facts与参数/证据读取在授权前后复核生命周期；同ID重建不恢复旧句柄资格 | [TS](../typescript/test/tool-facts-end.test.ts)、[Python](../python/tests/test_tool_facts_end.py)、[Rust](../rust/tests/tool_argument_storage.rs) |
| R05 · P2 | response/context：先基础read与生命周期，再定位ref；完全撤权时known/unknown均拒绝，原来源授权继续独立检查 | [TS](../typescript/test/core.test.ts)、[Python](../python/tests/test_read_snapshot.py)、[Rust](../rust/tests/runtime.rs) |
| R06 · P2 | workflow事实：每项携带真实conversationId，并保留investigationRef；查询scope互斥不影响结果身份 | [TS](../typescript/test/tool-facts-end.test.ts)、[Python](../python/tests/test_tool_facts_end.py)、[Rust](../rust/tests/tool_facts_end.rs) |
| F01 · P1 | 旧recover不接管同ID新对象：原对象快照与新对象close/resume资格分离，授权等待不持结构门 | [TS](../typescript/test/session-management.test.ts)、[Python](../python/tests/test_session_metadata_delete.py)、[Rust](../rust/tests/recovery_snapshot_consumer.rs) |
| F02 · P1 | 大工具参数：原toolCalls/arguments唯一持久来源，call绑定原响应，prepared独立冻结；超限/写失败为未执行事实，冷恢复不重parse | [TS](../typescript/test/tool-facts-end.test.ts)、[Python](../python/tests/test_tool_arguments_storage.py)、[Rust](../rust/tests/tool_argument_storage.rs)、[三语言HTTP/SSE](../scripts/check-tool-arguments-contract.py) |

实现归档：[生命周期与事实读取](../openspec/changes/archive/2026-10-30-repair-sdk-read-lifecycle/proposal.md)、[正文表示](../openspec/changes/archive/2026-10-30-deduplicate-model-response-storage/proposal.md)、[恢复身份](../openspec/changes/archive/2026-10-30-bind-recovery-snapshot-identity/proposal.md)、[工具参数](../openspec/changes/archive/2026-10-30-persist-tool-arguments-once/proposal.md)。原始反例、manifest及观察结果保留于[初审](reviews/sdk-updates/README.md)和[追审](reviews/sdk-repair-followup/README.md)，不将修复后结果写回原始证据。

### 本轮文档与回归复核

复核发现验收描述曾把部分“已有实现”扩大成“存在直接反例回归”：Python缺少F01完整同ID重建/close门闩；Rust缺少R03/R04/R05的直接API断言及R06的双身份断言。本轮补齐这些测试，未发现新的生产实现缺陷。F01三语言测试还在新对象close到显式resume之间检查execute授权次数；Python负控临时换回旧ID-only恢复算法时，新断言确定失败，避免模型job尚未调度造成漏检。

TypeScript针对性 **166** 项通过；Python新增F01后全量 **488** 项通过；Rust补齐反例后默认/MCP全量、fmt通过。本轮重跑HTTP15、workflow15、delegation4、session-management11、context9、activity8、large-response7、tool-arguments9，共 **78** 项三语言共同对照通过。此前完整 **152** 项及实际分发包消费是上一轮完整验收记录，不声明本轮重跑全套包消费者。

当前API和装配说明分别见[服务接口](design/service/02-api.md)、[Channel](design/service/03-channels.md)和三语言README。动态计划组合、steer/interrupt、手动/提前压缩、并行工具批次、权限模型分类、按需skill工具、通用hook、跨session report与feedback仍未交付；研究、目标设计和历史记录均须保留其状态标记。

## 同树 conversation 等待（2026-10-29）

[extend-conversation-wait](../openspec/changes/archive/2026-10-29-extend-conversation-wait/proposal.md) 已完成三语言。复用 observe 的显式 ID 同树状态/等待入口，省略仍为直接 child，cancel 控制范围不扩大。依赖从原 ToolCall 的首次派发和 parent 必须收尾 child 的关系派生；串行检查后才挂起，闭环为 wait-deadlock 普通工具回执，不创建边账本或等待任务。消息/终态解除依赖，通知注册后重查，原调用显式恢复且不重复 attempt。创建回执附原 ID 的 wait 参数，最深层也有独立工作结束后等待原依赖的指引。

TypeScript 全量 370 项与随后 self snapshot 定向/最终 tarball 消费、Python 全量 473 项及默认/MCP 的 sdist→wheel、Rust 默认/MCP 全套与实际 crate 源码外消费均通过。新[共同检查](../scripts/check-conversation-wait-contract.py) 9 情景三语言一致，覆盖兄弟、两方/三方环、自等、祖先隐式环、消息、跨根、取消范围及 SIGKILL/只读启动/显式恢复；调用计数和创建回执由实际公开协议检验。相关 delegation 4、workflow 15、configuration 3、activity 8 共 30 项复验通过；其余既有共同场景保持历史验收记录，不宣称本轮重跑。

真实证据为本机受控 HTTP/进程及真实分发产物消费。Grow 研究记录与源码说明放在归档设计，不复制其 wait-all、独立 task 和 synthetic-turn 合同；没有新做 Solaris 真实模型遵循率或生产 IAM/provider 验证。新检查已接入 CI，未宣称远端 CI 运行。包和既有 schema 保持 0.1.0，Rust target 在共同验收后清理。


## Session 元数据与静止删除（2026-10-29）

[manage-session-metadata-and-deletion](../openspec/changes/archive/2026-10-29-manage-session-metadata-and-deletion/proposal.md) 已完成三语言，本轮八项 SDK 更新全部交付。metadata 随首次初始化原子保存，同 ID 重试保留原值，view/list 返回授权副本；普通业务 ID 没有唯一性语义。server 删除入口与接纳/生命周期串行化，忙碌明确拒绝，不隐式取消；接受后 rename 到 sessions 集合外，再清理该对象文件。旧句柄永久失效，同 ID 可显式重建。

TypeScript 全量 369 项、Python 470 项、Rust 默认/MCP 全套及三语言源码外 tarball/wheel/crate 消费通过。Rust 最后的 DELETE no-store 头修正经过 HTTP 专测、examples 和分发消费复验。原生覆盖迟到授权跨同 ID 重建、loop、清理失败不可复活、关闭等 I/O；修正 Rust 调用方取消导致删除收尾丢失、Python 等锁期间关闭导致迟到 I/O 的竞争。

共同检查全部复验：workflow 15、delegation 4、configuration 3、model/usage 23、HTTP 15、Journal 8、timeline 4、storage ownership 7、rebind 10、activity 8、reasoning 10、context 9、session management 11，合计 **127 项**三语言一致。全部脚本已接入 CI，未宣称远端 CI 已运行。受控 I/O、真实本机 HTTP/进程/SIGKILL 和分发包消费不外推为生产 provider/IAM 或主机断电证据。包和既有 schema 保持 0.1.0，Rust target 在验收结束后清理。


## 冻结请求上下文预算（2026-10-29）

[expose-context-budget](../openspec/changes/archive/2026-10-29-expose-context-budget/proposal.md) 已完成三语言。按 requestRef 读取原模型窗口、已保存的输入估值、冻结输出预留、原 headroom 与剩余空间；未完成结果也可查询，rebind/rewind 后保留原预算。估值与 provider usage 分开，不使用 session 累计 token，不执行模型/压缩/写入。

TypeScript 361、Python 457、Rust 默认/MCP 全套及三语言源码外分发消费通过；新增 context 9 项三语言一致，reasoning 10 项和 rebind 10 项复验通过，累计共同场景 116 项。补齐撤权后未知 requestRef 的基础 read 检查；Rust 测试按模型身份选请求，消除多请求 turn 中按排序误取旧 ref。合法 provider 仍须配置窗口，null 投影不放宽请求接纳。新增的存储独占、绑定、活动、reasoning 和 context 共同检查已接入 CI，未宣称远端 CI 已运行。本机受控 provider/进程证据不扩大为生产联调或断电保证；版本保持 0.1.0。


## Reasoning 内容通道（2026-10-29）

[stream-reasoning-content](../openspec/changes/archive/2026-10-29-stream-reasoning-content/proposal.md) 已完成三语言。Chat Completions reasoning_content 贯通 typed blocks、隔离 attempt 预览、原响应持久接纳、主 input 与 session/conversation SSE、历史和 response 读取；wire续接保留真实 reasoning。业务 output 保持原语义，未接纳内容不会被重连确认为历史。

最终 TypeScript 358、Python 455、Rust 默认/MCP 全套及三语言源码外分发消费通过；reasoning 10 组加旧 97 组合计 107 组全部三语言一致。额外原生覆盖 scope/兄弟内容隔离、并行请求、同 commitSeq 清空预览、输出边界、撤权、写入失败恢复及不可变块。SDK 三语言 partial/delta 字段已对齐；逐 token 不复制完整 SSE 前缀。aiohttp/Axum 示例先关闭 core 再排空无限 SSE，避免停机死等。全部为本机受控协议/进程证据，生产 BYOK/IAM/断电未验证；不宣称其他 provider 协议支持。


## Session 活动与工具事件（2026-10-29）

[expose-session-activity](../openspec/changes/archive/2026-10-29-expose-session-activity/proposal.md) 已完成三语言。原 Journal 派生活动、请求与工具状态；session/conversation 观察和 interactive 工具值读取已交付。当前分支与 loop 活动/最近轮不混入废弃工作；工具摘要不泄露值，真实首次派发时间同批保存，当前调用资格退出后不能继续显示 running。

TypeScript 347、Python 449、Rust 默认/MCP 全套及三语言源码外分发消费通过；新增 activity 8 组，加旧 89 组共同对照合计 97 组全部通过。原生覆盖父子、workflow 根、loop、工具错误/未知、撤权、冷读、70 工具长历史重连，以及开始时间与游标不可跨范围。SSE 观察器的 socket/response 双关闭修为有序收尾，测试线程异常仍使主测试失败。没有生产 provider/IAM/断电验收，不据此宣称外部服务已联调。


## 显式会话绑定（2026-10-29）

[add-session-rebind](../openspec/changes/archive/2026-10-29-add-session-rebind/proposal.md) 已完成三语言。全局 implementationHashes 按 channel 注册；create/open/recover 分工明确，缺失 open 不建空会话。interactive 在初始或 turn 收尾边界可通过 configure 授权显式 rebind，追加新快照，只影响未来输入；旧历史、模型请求、工具来源与用量沿原绑定，rewind 也继承截点绑定。workflow/checkpoint 迁移不在首版范围。

TypeScript 339、Python 441、Rust 默认/MCP 全套、源码外 tarball/wheel/crate 默认及 MCP 消费通过。共同 rebind 10 项、原有 72 组、存储独占 7 项均三语言一致（89 组）。原生补齐旧工具移除/新工具加入、原工具来源对新模型的 read 授权、授权等待跨绑定、关闭竞争、冷读及显式恢复。检查了相同已提交结果和请求不重算、Journal 原子批次与修尾；不把本机受控进程/provider 证据外推为生产联调或断电验证。TypeScript 全量 fixture 的 hash map 覆盖错误已修正，新增原输入索引访问保持常数。


## 存储卷进程独占（2026-10-29）

[enforce-storage-ownership](../openspec/changes/archive/2026-10-29-enforce-storage-ownership/proposal.md) 已完成三语言。OS 锁覆盖 server/卷生命周期，在任何 Journal 打开、写入、修尾前获取；初始化失败及正常/异常退出释放，关闭先等待受控 I/O，失败清理不跳过其他资源。锁文件保留，第二 owner 返回 volume-already-open/409 与 storage-owner 详情，不按 PID/超时猜测锁失效。

TypeScript 333 项、Python 431 项、Rust 默认/MCP 全套及三语言源码外 tarball、wheel、crate 消费通过。新增[进程对照](../scripts/check-storage-ownership-contract.py)7项结果一致；HTTP 15、Journal 8、configuration 3、delegation 4、timeline 4 组相关共同验收通过。根和三语言 OpenSpec strict、Rust fmt、diff check 通过。首轮共同检查发现 TS CLI 隐去了所有启动错误码，现只输出可信 ServiceError.code，保留其他错误的固定消息；进程对照复验通过。

没有新增默认第三方依赖：Node 内置 SQLite 仅持有独占事务，无业务表；Python 使用 OS 文件锁；Rust 使用标准 File 锁并声明最低 1.89。实测主机为 macOS/POSIX，Python Windows msvcrt 分支尚无 Windows 实机证据。锁不扩展为多 worker 调度、跨语言数据卷互开或分布式保证，也不提高原有断电持久性承诺。首次正式发布前仍为 0.1.0；Rust 编译残留已按验收边界清理。


## 结构化服务错误（2026-10-29）

[add-structured-service-errors](../openspec/changes/archive/2026-10-29-add-structured-service-errors/proposal.md) 已完成三语言。可选 JSON object details 随原服务错误、停态/终态和 ToolCall 保存，贯通 SDK、HTTP、SSE、工具事实和冷读；源读取、目标/代数/容量及 conversation 工具范围可给出有限定位信息。无 details 的旧错误形态保持；诊断不包含工具参数/结果、credential 或私有路径。

TypeScript 330 项、Python 429 项、Rust 默认/MCP 全套通过；三语言实际分发包源码外消费通过。72 组共同对照及来源读取诊断的字段一致性通过；根及三语言 OpenSpec strict 通过。新详情的 JSON object 类型、同身份不可改/删/后补、取消/首停止优先和写失败均做对抗验证；没有为让错误可达而移除 target enum。Rust target 在本轮验收后清理。

版本和既有 schema 仍为首次发布前 0.1.0；没有发布 registry。证据为受控 provider、本地 MCP 和进程恢复，不扩展为外部 IAM 或断电保证。


## Conversation 工具授权收敛（2026-10-29）

[simplify-conversation-tool-authority](../openspec/changes/archive/2026-10-29-simplify-conversation-tool-authority/proposal.md) 已完成三语言：全局用户 Tools/MCP 注册明确为 registeredTools；channel 工具上限与 conversation 选择求交，省略只在 conversation 创建时继承，直接 request 保持无工具。移除公开 role/modelTools，具名配置和持久选择分别使用 configurations/configurationKey。child 能力按目标、channel、输入和当前授权获得；材料来源继续真实传播并逐次 read 授权，不要求能够执行来源工具。系统工具、出生上限、控制归属、原期限、冻结请求和停止/收尾继续受原合同约束。

| 实现 | 验证 | 分发消费 |
|---|---|---|
| TypeScript | 325 项原生测试；异构父子、显式 read 拒绝后父继续执行及恢复对抗 | tarball 源码外消费及显式 MCP |
| Python | 419 项原生测试；异构工具、来源拒绝及恢复 | 默认与 MCP extra 的非 editable wheel 源码外消费 |
| Rust | 默认与 MCP 全套；新增工具选择和来源授权对抗 | crate 源码外默认/MCP 消费 |

三语言共同 workflow 15、delegation 4、configuration 3、model/usage 23、HTTP/SSE/取消/SIGKILL 15、Journal 8、timeline 4，共 72 组通过。根及三语言 OpenSpec strict 通过。共同对照修复了 TS 目标来源 read 拒绝误终止父流程，并纠正配置 fixture 用协议派发数代替持久 attempt、用动态 commitSeq 判断业务状态不变的计量口径。原生回归、对应包消费及共同对照均复验；没有通过重试墙掩盖失败。

仍属首次正式发布前 0.1.0；本项是明确的 API/内部记录破坏性更新，旧装配需改为 registeredTools/configurations 并删除 modelTools；不提供旧内部日志自动迁移。没有新增已交付 schema 名称或发布 registry。证据范围为受控 provider、本地 MCP 和进程恢复，未扩大真实 IAM/provider 或断电验证。后续七项 SDK change 仍在独立排队。


基线为 `9253eaf`（W-05），目录迁移提交为 `3731b8a`，原生 SDK 实现提交为 `7a9d851`。历史归档任务保留原记录；新增语言按共享 spec 验收，初始化 package/crate 或编译通过不代表整个 change 完成。

| Change / 共享合同 | TypeScript | Python | Rust |
|---|---|---|---|
| build-durable-generation / session-service、generation-channel | 179 项全量回归基线通过 | 已实现；回归通过 | 已实现；回归通过 |
| add-tool-workflows / workflow-channel、tool-conversations | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-interactive-channel / interactive-channel | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-loop-channel / loop-channel | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-blocking-compaction / tool-conversations 增量 | 同上 | 已实现；回归通过 | 已实现；回归通过 |
| add-supervised-delegation / conversation-delegation | 已实现；283 项回归及 tarball 消费通过 | 已实现；384 项回归及双 wheel 消费通过 | 已实现；默认 151 / MCP 156 项及双 crate 消费通过 |
| add-session-configuration / session-configuration | 已实现；315 项及 tarball 消费通过 | 已实现；411 项及默认/MCP wheel 消费通过 | 已实现；默认 171 / MCP 176 项及 crate 消费通过 |
| audit-session-configuration-boundaries / 配置边界复核 | 320 项及 tarball 消费通过 | 416 项及默认/MCP wheel 消费通过 | 默认 177 / MCP 182 项及 crate 消费通过 |

## 配置接纳、权限与预算对抗复核（2026-10-27）

以 `3f8df18` 为基线，[审查记录](native-sdk-audit.md#会话配置与委派预算提交边界复核2026-10-27)保存实际反例、修复及测试入口。根合同明确授权等待期间更新默认值时重新授权、原输入的幂等读取，以及共享逻辑额度独立于宿主原 turn/重试上限；仍为初始 schema `0.1.0`。

| 实现 | 最终回归 | 源码外消费 |
|---|---|---|
| TypeScript | **320 项**；配置及本轮审查专项共 **24 项** | 实际 tarball **1 项**，默认无 MCP 与显式 MCP，含完整配置/竞争 fixture |
| Python | **416 项** | 默认及 MCP extra 的 sdist→wheel 均通过，完整配置/竞争 fixture 与委派消费者通过 |
| Rust | 默认 **177 项**／MCP **182 项**，均含 3 项 doctest；fmt、examples 通过 | 实际 crate 默认 **4 项**／MCP **5 项**消费者及完整配置/竞争 fixture 通过 |

Rust 外部输入及 loop 定时输入现在先授权捕获的选择，锁内重比后才接纳；ask 超额时不冻结请求。TypeScript/Python 恢复同一 safe ToolCall 时保留宿主原重试额度，业务取消仍不可恢复执行。三语言对迟到的重复 ID 重新检查原输入 read 权限；无输入的 metadata read 不要求默认模型，生成接纳与成果读取分别检查待选及原冻结模型。Python 还在组合预算运算前拒绝非法 limits 形状。

共同对照复跑 **69 组**既有场景及[配置 fixture](../scripts/configuration-contract-fixture.md)的队列、模型额度、工具额度、授权竞争四个场景。新增竞争验证 B 被拒绝时零接纳/零派发，同 ID 后续以 B 完成且冷读取不重采样；与真实分发包中的同一公开 API 适配程序使用相同预期。结果由[共同检查](../scripts/check-configuration-contract.py)及各原生失败/恢复测试验证。

[本 change](../openspec/changes/archive/2026-10-27-audit-session-configuration-boundaries/tasks.md)完成三语言补齐后归档。包及 schema 版本仍为 `0.1.0`；本轮仅为受控模型、本机/MCP、本地关闭与恢复验证，没有扩大真实 provider/IAM 验收。最后清理本项目 Rust target，释放 **4.8 GiB**，保留锁文件及全局缓存。

## 会话受限配置与输入树预算（2026-10-27）

[共同合同](../openspec/specs/session-configuration/spec.md) 定义 channel 显式开放的 conversation 指令预设、模型、输出预算、工具、输入预算、委派限制和 skills。GET/PUT `/configuration` 只返回选项及选择元数据，configure 独立授权。会话默认值随分支保存，已接纳输入和其子项、ask、压缩、重试及恢复沿用原冻结选择。新 session 读取最新 SKILL.md，既有 session 使用原目录快照，删除源目录后仍能恢复。

| 实现 | 最终回归 | 实际分发产物消费 |
|---|---|---|
| TypeScript | `npm test` **315 项**，含配置专项 **19 项**；类型构建通过 | tarball **1 项**，源码外安装、默认无 MCP 与显式 MCP；完整配置 fixture 结果断言通过 |
| Python | pytest **411 项** | sdist→wheel，默认和 MCP extra 均在源码外新 venv 消费，完整配置 fixture 结果断言通过 |
| Rust | 默认 **171 项**／MCP **176 项**，含 3 项 doctest；examples 构建及 fmt 通过 | 实际 crate 解包至源码外，默认/MCP 消费及完整配置 fixture 结果断言通过 |

对抗审查修复并验证：配置读写权限分离；更新未来默认值不依赖旧模型或历史工具成果权限；关闭/恢复期间的更新不能越过提交资格；排队输入冻结；主 conversation 工具出生上限和配置重置；创建提示与实际调用使用同一代数限制；delegate、workflow 直接请求和 ask 使用所属输入模型、预算及技能正文；当前及历史技能来源继续参与执行/读取授权。共享模型／工具额度从原请求与 ToolCall 事实派生，最后额度竞争、超额工具不执行、根输入停止、配对回执和冷恢复均有受控验证。

同轮共同回归：[HTTP](../scripts/check-http-contract.py) 15 组、[workflow](../scripts/check-workflow-contract.py) 15 组、[timeline](../scripts/check-timeline-contract.py) 4 组、[Journal](../scripts/check-journal-contract.py) 8 组、[模型/用量](../scripts/check-model-usage-contract.py) 23 组、[委派](../scripts/check-delegation-contract.py) 4 组，合计 **69 组**。新增[配置检查](../scripts/check-configuration-contract.py)比较队列冻结、整树模型额度和整树工具额度三个场景，三语言结果一致；共同检查及实际包消费均断言真实公开 API/协议结果。配置检查已接入 CI，没有宣称远端 CI 已运行。

根合同、语言约束和实现同步完成；[change](../openspec/changes/archive/2026-10-27-add-session-configuration/tasks.md) 归档。整体、三语言包及 11 项共同 schema 保持首次正式发布前的 **0.1.0**；没有发布 registry，也不提供旧内部日志自动迁移。验证范围为受控模型、本机/MCP 与本地进程恢复，未扩大真实 provider 联调范围。完成共同检查后清理本项目 Rust target，释放 **5.5 GiB**，保留锁文件和全局缓存。

## 父子 conversation 委派（2026-10-27）

[共同合同](../openspec/specs/conversation-delegation/spec.md) 先于三语言实现更新。workflow 父调查、interactive 主 turn 和 loop 调查复用原 conversation/ToolCall；创建立即返回，多个 child 并行，父级使用 create/observe/cancel 与 ask/send 协调。IDLE 挂起原观测调用，通过提交通知唤醒，没有轮询采样或额外模型 attempt；ask 是计入发送方原模型额度和 submission 的无工具请求。

| 实现 | 本轮验证 | 实际分发产物 |
|---|---|---|
| TypeScript | `npm test` 283 项，其中委派 13 项；原生 spec strict 通过 | `npm run test:package` 1 项；源码外 tarball 消费双模式委派，默认无 MCP，显式 MCP 路径通过 |
| Python | pytest 384 项，其中委派 15 项；原生 OpenSpec 3/3 | 默认及 MCP extra 的 sdist→wheel 非 editable 消费通过，均运行双模式委派 |
| Rust | `cargo test --locked` 151 项、MCP 156 项，其中委派 11 项；fmt 与原生 OpenSpec 3/3 | 实际 `.crate` 解包至源码外，默认 4 项、MCP 5 项消费者通过，包含双模式委派 |

[check-delegation-contract.py](../scripts/check-delegation-contract.py) 对两种 channel 比较真实重叠创建、观测终态、ask 回答及次数、最深代创建工具隐藏，三语言结果一致。原生专测补充单许可等待、伪造创建拒绝、容量/稳定 key、越级控制、局部失败/取消、迟到工具结果、send/end 竞争、冻结 ask、关闭重开、原 ID 与原期限恢复、主公开流隔离和 full/hot 损坏记录拒绝。三语言共同 workflow 回归 15 组、HTTP/SSE/取消/SIGKILL 恢复 15 组结果一致。

对抗审查补齐并验证：内部消息的接收目标与原 call 参数绑定；嵌套 ask 保留原工具来源；send 同时检查接收方出生能力与当前读取权，原来源随接收、消费和再次转述保留；ask 在冻结请求同批占用发送方 maxModelCalls。观察 ID 上限统一为 100，不静默截断。所有改动归入首次正式发布前的 0.1.0，未发布 registry、未递增包或 schema 版本。

上述全量与包消费后，最后统一空 targets 边界：允许空映射，用合法的拒绝全部目标 schema 代替空 enum。TypeScript 委派 13 项、Python 2 项定点、Rust 委派 12 项再次通过；没有把这次定点验证记成重跑全部测试或重新打包。

以上为受控本地验证及实际分发消费，没有新增真实 provider/IAM/远端 MCP 联调或主机断电证据。各语言实现细节与逐项测试见对应 docs；原历史归档计数保持不变。[本 change](../openspec/changes/archive/2026-10-27-add-supervised-delegation/tasks.md) 已归档；共同验证后清理本项目 Rust target 4.4 GiB，保留锁文件与全局缓存。

每列完成须核对 SDK/HTTP、当前权限、持久接纳和原 ID 去重、冻结请求及原期限/额度恢复、取消与关闭竞争、工具结果未知及证据持久化、历史与工具配对、消息分页/SSE、预算与压缩采用。具体测试组织、示例及命令见 [TypeScript](../typescript/docs/development.md)、[Python](../python/docs/development.md)、[Rust](../rust/docs/development.md)。本表只汇总共同合同的交付状态。

真实 BYOK 联调仅在 TypeScript 的限定 BigModel endpoint 通过。其他语言的受控模型、HTTP 和 MCP fixture 不应表述为真实 provider 联调。

## 原生 SDK 首次交付验证（2026-10-26，历史记录）

- TypeScript：179 项通过；SDK 自引用导入和发布包代码/类型声明核对通过。
- Python：45 项通过；受控 generation 示例通过，wheel/sdist 构建成功。
- Rust：包含 MCP 的 37 项测试通过；示例编译及受控 generation 示例通过。

Python 的 [运行时](../python/tests/test_runtime.py)、[停止/授权/恢复边界](../python/tests/test_boundaries.py)、[压缩恢复](../python/tests/test_compaction_recovery.py)、[读取快照](../python/tests/test_read_snapshot.py)、[HTTP/SSE](../python/tests/test_http.py)、[日志](../python/tests/test_journal.py)、[模型协议](../python/tests/test_protocol.py) 和 [MCP](../python/tests/test_mcp.py) 测试分别覆盖上述合同。

Rust 的 [运行时](../rust/tests/runtime.rs)、[压缩与工具恢复](../rust/tests/recovery.rs)、[读取快照](../rust/tests/read_snapshot.rs)、[HTTP/SSE](../rust/tests/http_sessions.rs)、[HTTP 错误](../rust/tests/http.rs)、[日志](../rust/src/internal_tests/journal.rs)、[模型协议](../rust/tests/protocol.rs) 和 [MCP](../rust/tests/mcp.rs) 测试分别覆盖上述合同。

新增语言的 Dockerfile 提供部署配方，本次未构建或运行这两个镜像。验证范围不包含真实 provider、IAM 接入、跨语言数据卷互开或容量承诺。

## 后续对抗性审查

基于 `accc107` 的逐项审查发现了首次回归未覆盖的取消、恢复、workflow 并发、正文事件与摘要来源偏差，已修复并补齐回归。该轮验证为 TypeScript 182 项、Python 76 项、Rust 64 项，7 项 OpenSpec 规格校验通过。具体问题、对应规格与测试见[审查记录](native-sdk-audit.md)。该轮按既有规格修正实现，不新增共享能力。

文档分层整理只调整规格和说明的归属，没有重新运行上述运行时验收。语言实现约束分别见 [TypeScript](../typescript/openspec/README.md)、[Rust](../rust/openspec/README.md)、[Python](../python/openspec/README.md)；本表不要求三种语言复制模块树或内部机制。

## 语言原生架构调整（2026-10-26）

第一轮完成四个语言内部 change，保留共同 HTTP 字段、接纳、停止和恢复合同。实现决策及故障证据保存在各语言目录。

| 语言 | 已完成并归档的 change | 验证 |
|---|---|---|
| TypeScript | [可选 MCP 子路径](../typescript/openspec/changes/archive/2026-10-26-make-mcp-optional/proposal.md)：核心 SDK 可独立安装，MCP 从 `solaris-agent/mcp` 导入 | 全量 182 项、真实打包消费 1 项和类型检查通过；消费测试覆盖未安装及显式安装 MCP |
| Rust | [共享不可变记录快照](../rust/openspec/changes/archive/2026-10-26-share-record-snapshots/proposal.md)：后续提交不会改变既有读取或冻结请求 | 全 feature 68 项、默认 examples 检查与 server 构建通过；覆盖长历史共享、拒绝提交、写入失败、取消、失权和工具配对 |
| Python | [日志进程持久性](../python/openspec/changes/archive/2026-10-26-fix-journal-process-durability/proposal.md)、[模型 HTTP 客户端复用](../python/openspec/changes/archive/2026-10-26-reuse-model-http-client/proposal.md) | 全量 91 项通过；覆盖接纳及完成后 SIGKILL、短写和失败不发布、凭证与 Cookie 隔离、取消和关闭释放、101 请求无额外连接池排队 |

[共同 HTTP 检查](../scripts/check-http-contract.py) 在该轮三语言实现上通过：相同请求的 13 组稳定可观察结果一致。检查同时覆盖观察断开、成功与取消的先后、截断输出、完成后 SIGKILL 不重采样，以及在途 SIGKILL 后以相同冻结请求恢复；模型调用次数也参与比较。运行方法与范围见[开发入口](development.md#同一-http-合同的三语言检查)。这项检查使用本地模型 fixture；不代表所有 channel 的行为等价证明，也不扩大到真实 provider、IAM、Docker 或主机断电验收。

该轮根层与语言层规格及活动 change 共 15 项 strict 校验通过，四个新归档也单独通过 strict 校验；171 篇 Markdown 的 740 个本地链接检查通过。验证结束后已清理本项目 Rust `target/`（1.6 GiB），保留锁文件及全局依赖缓存。

该轮另将五项架构债务拆成独立 change，当时未实施。后续处理与验收如下，前述历史测试计数保留不变。

## 五项架构债务处理（2026-10-26）

五项分别完成评估、必要实现和对抗审查后归档。没有新增共享功能；语言内部结构可以不同，合法公开字段、接纳、停止和恢复语义保持共同合同。

| 独立 change | 最终决策与交付 | 验证重点 |
|---|---|---|
| TypeScript [官方模型 SDK 评估](../typescript/openspec/changes/archive/2026-10-26-evaluate-official-model-sdk/proposal.md) | 保留当前 fetch/SSE 实现，未引入候选生产依赖；评估完成不等于 SDK 迁移 | 官方 `openai@7.43.0` 与当前实现的 33 组同字节对照；typed stream 丢失终止证据，raw Response 保留字节但不能省去现有解析责任。实验及取舍见[评估记录](../typescript/docs/model-sdk-evaluation.md) |
| TypeScript [core 职责拆分](../typescript/openspec/changes/archive/2026-10-26-separate-core-runtime-concerns/proposal.md) | 持久记录类型、只读投影和唯一校验实现形成内部模块，运行状态及调度仍由 core 持有 | 迁出表达式及保留执行分支逐字比对，模块无反向依赖；损坏日志、冻结请求、取消/恢复、观察权限和工具配对回归 |
| Rust [阻塞存储隔离](../rust/openspec/changes/archive/2026-10-26-isolate-blocking-storage/proposal.md) | 异步 runtime 隔离文件等待，同 session 仍按单一提交顺序发布 | 慢重放期间其他 session 公开读取可推进；取消等待不遗失写入，close 接管在途操作，旧调用不越过关闭，部分写入不发布，附件配对保持 |
| Rust [模型 attempt 类型化](../rust/openspec/changes/archive/2026-10-26-type-core-records/proposal.md) | 以工作类型和互斥终态承接模型登记、重试、累计 usage 及摘要额度；JSON 日志仍为唯一持久事实 | 旧合法 wire fixture 往返、未知计量和扩展字段保留；拒绝损坏字段及冲突状态，验证 serde 不吞错或覆盖类型化新值。不宣称整个 core 已类型化 |
| Python [存储移出事件循环](../python/openspec/changes/archive/2026-10-26-move-storage-off-event-loop/proposal.md) | 文件等待在线程执行，资格检查、候选构造及记录/事件发布仍归事件循环 | 短写、部分写和完整落盘后结果不明；重复取消、同 session 排队重查、关闭接管、工厂卷归属、旧 loop 恢复失效，以及大附件配对后真实 SIGKILL 恢复 |

最终原生验收：TypeScript `npm test` **182/182**，类型检查与真实打包消费者 **1/1**；Rust `cargo test --locked --all-features` **78 项**，全 feature examples 检查及默认 server 构建通过；Python `python/.venv/bin/python -m pytest -q python/tests` **115 项**。各 change 保存各自执行时的测试计数和失败路径证据。

独立审查后再次运行 [check-http-contract.py](../scripts/check-http-contract.py)，最终三语言的 **13 组稳定公开结果一致**，包括 HTTP 错误与字段、接纳去重、SSE 观察断开、取消与成功顺序、截断输出、完成后 SIGKILL 不重采样、在途冻结请求恢复及模型调用次数。此前还分别验证 TypeScript/Rust 存储候选和 TypeScript/Python 候选，最终结果以三语言同轮检查为准。

慢文件 fixture 证明调度隔离，不代表生产吞吐或尾延迟承诺。Python 提交校验/编码仍占用事件循环，线程回放仍受 GIL 影响；Rust 单 session 读取仍等待其存储事务。具体测量和资源边界见各语言文档。真实 provider、IAM、Docker、跨语言数据卷和主机断电的验收范围没有扩大。

归档后，根层与语言层当前规格 **10/10**、三个语言目录的归档 change **9/9** 均通过 strict 校验；172 篇 Markdown 的 789 个本地链接及代码围栏检查通过，`git diff --check` 无错误。最终联测后已清理本项目 Rust `target/`（2.1 GiB），保留锁文件和全局依赖缓存。

## 核心 SDK 包边界与分发验收（2026-10-26）

[prepare-consumable-core-sdk](../openspec/changes/archive/2026-10-26-prepare-consumable-core-sdk/proposal.md) 收敛三语言公开入口，业务项目通过包依赖获得核心更新。TypeScript 工厂只提供服务操作；Python 将服务和 workflow 控制状态标为私有并隔离装配定义；Rust 通过私有模块及根导出保留扩展接口。共同 HTTP、数据和恢复语义保持原合同；详细发现、修复和验收边界见[审查记录](native-sdk-audit.md#核心包边界复核初始-010)。

整体、三语言包及六项共同 schema 均为 **0.1.0**。这些是首次正式发布前的实现与本地消费验证，没有递增版本、创建发布 tag 或发布到 registry。

| 实现 | 本轮回归 | 实际包消费者 |
|---|---|---|
| TypeScript | `npm test` **182/182**、`npm run check` 通过 | tarball 消费 **1/1**，含默认无 MCP 与显式 MCP、公开类型负例、原选项/工具突变、generation 与 workflow/native tool、关闭重开与原 ID 去重 |
| Python | pytest **118 项**通过 | 从真实 sdist 构建 wheel，干净 venv 非 editable 安装；默认与 MCP extra 均通过，执行 generation、workflow/native tool，验证工具结果及已完成工作重开去重 |
| Rust | 默认 **80 项**、全 feature **84 项**通过；含 3 项私有模块编译失败文档测试；默认及全 feature examples 检查、server 构建、fmt 通过 | 解包实际 `.crate`，独立 consumer 默认 **2 项**、MCP **3 项**通过；公开 trait、generation、workflow/native tool、关闭重开与显式恢复、原 ID 去重 |

最终同轮 [HTTP 检查](../scripts/check-http-contract.py) 三语言 **13 组稳定结果一致**，覆盖 generation 的 HTTP/SSE、接纳去重、观察断开、取消顺序、截断输出及 SIGKILL 后已完成结果和冻结请求恢复。该检查不扩展为所有 channel 的行为等价证明或真实 provider 验收。

`check-release.py --tag v0.1.0` 通过，错误 tag `v0.2.0` 按预期拒绝。CI YAML、构建路径和包消费顺序已审查，实际 npm tarball、wheel/sdist、crate 已生成至本地 `dist/sdk/`；未在远端执行 GitHub Actions。归档后当前根层/语言层规格 **10/10** strict 通过，根目录 7 项归档任务完成检查通过；176 篇 Markdown 的 822 个本地文件链接及代码围栏检查通过，`git diff --check` 无错误。最终清理本项目 Rust `target/`，释放约 **5.9 GiB**，保留锁文件和全局依赖缓存。

## Workflow 工具事实与 end 交付（2026-10-26）

[add-committed-tool-facts](../openspec/changes/archive/2026-10-26-add-committed-tool-facts/proposal.md) 与 [add-workflow-end-tool](../openspec/changes/archive/2026-10-26-add-workflow-end-tool/proposal.md) 完成三语言实现、独立对抗复核和实际分发包消费后归档。共同规格定义本机/MCP 一致的执行事实、有界只读、必备 end、自动完成提示、候选关联与停止/恢复；语言层规格与 docs 分别描述类型、协程、所有权和持久提交机制。以下记录不改写前文历史计数。

| 实现 | 最终回归 | 实际包消费者 |
|---|---|---|
| TypeScript | `npm test` **205/205**，`npm run check` 通过 | 真实 tarball **1/1**；默认无 MCP 与安装可选 peer 后的受控 HTTP MCP，取证、end、公开事实/值读取、重开只读 |
| Python | pytest **160 项**通过，含 **42 项**新调查/事实测试 | 从 sdist 构建 wheel，源码外干净 venv；默认无 MCP 的 Sentinel 形态三阶段流程及 MCP extra 均通过，父流程按候选和事实门控 |
| Rust | 默认 **95 项**／MCP **100 项**通过，含 3 项 compile-fail doctest；server/workflow 示例构建及 fmt 通过 | 实际 `.crate` 解包至源码外，默认 **2 项**／MCP **3 项**消费者通过 |

最终同轮 [workflow 检查](../scripts/check-workflow-contract.py) **10 组**场景全部通过；[HTTP 检查](../scripts/check-http-contract.py) **13 组**稳定结果三语言一致。前者覆盖直接 end、本机取证、明确失败、结果未知、无效参数纠正、混合/多个 end、文本停止、缺少 schema、拒绝 end，同时比较真实提示/工具定义、候选来源、调用次数与重开后的固定事实边界。分页、撤权、停止和各提交边界恢复由原生测试补足，具体修复见[审查记录](native-sdk-audit.md#workflow-end-与工具事实复核初始-010)。

整体、三语言包及共同 schema 仍为初始 **0.1.0**。已生成最新 `dist/sdk/` 产物，核对其中 TypeScript 构建文件、Python 源码及 Rust 源码与最终实现一致；本地打包不构成正式发布。验证后已清理本项目 Rust `target/`，保留 Cargo.lock、分发产物及全局依赖缓存。本轮只记录受控模型/native/MCP 与本地进程恢复，没有扩展真实联调范围。

归档后，根层及语言层当前规格 **10/10** strict 校验通过；根目录 **9 项**、语言目录合计 **9 项**归档任务完成检查通过。两个新增 change 归档前均通过 strict 校验，由 OpenSpec 合并共 **9 项**新增 requirement。185 篇 Markdown 的 897 个本地文件链接检查通过，`git diff --check` 无错误，`check-release.py --tag v0.1.0` 确认三种包/锁文件和六项共同 schema 映射一致。

## 遗漏 end 的有限纠正（2026-10-27）

[correct-missing-workflow-end](../openspec/changes/archive/2026-10-27-correct-missing-workflow-end/proposal.md) 在原 workflow／loop 调查内纠正正常无工具文本停止。非空原文、固定 system 反馈和消费原请求位置同批保存；后续采样沿原调用额度、期限和上下文预算，有效 end 才完成。未新增通用 resume、公开 API 或配置；旧终态不复活，SDK 不重执行已完成的同一次工具调用。

| 实现 | 最终回归 | 实际包消费者 |
|---|---|---|
| TypeScript | 全量 **227/227**，专项 **22/22**，类型检查通过 | tarball **1/1**，覆盖默认无 MCP 与可选 MCP；本机取证后文本停止、反馈、end 及重开 |
| Python | 全量 **189 项**，专项 **29 项**；含下一冻结请求启动后真实 SIGKILL 恢复 | 从实际 sdist 构建 wheel，默认与 MCP extra 均在源码目录外安装消费通过 |
| Rust | 默认 **102 项**／MCP **107 项**，均含 3 项 compile-fail doctest；示例构建及 fmt 通过 | 实际 crate 源码外消费默认 **2 项**／MCP **3 项**通过 |

三位 Sol agent 分别实现，交叉审查与父代理复核修复了反馈被压缩误认成用户输入、授权等待跨过子期限时的停止优先级、成功 child 在父检查点恢复时被追溯取消的问题。原结果、纠正批次、下一冻结请求恢复均有测试；详见[审查记录](native-sdk-audit.md#遗漏-end-纠正复核2026-10-27)。

冻结代码后同轮 [workflow 检查](../scripts/check-workflow-contract.py) **15 项**、[HTTP 检查](../scripts/check-http-contract.py) **13 项**通过。共同 workflow 比较实际下一 payload 的原文/反馈顺序、模型和工具次数、候选、工具事实及重开只读；新增持续遗漏耗尽原额度、空正文、先后取证与正常 stop 夹工具场景。HTTP 继续覆盖 SSE、取消及 SIGKILL 恢复。

整体、三语言包及共同 schema 保持初始 **0.1.0**。最新四个分发归档保存于 `dist/sdk/`，其中 **71 个**运行时/构建文件与最终源码逐字节一致。本地打包未发布至 registry。联测后清理 Rust `target/`，释放 **5.0 GiB**，保留锁文件、分发包及全局依赖缓存。验证范围为受控模型/native/MCP 和本地进程恢复，没有扩大真实联调范围。

OpenSpec 归档合并 **2 项新增、1 项修订 requirement**。归档后当前根层/语言层规格 **10/10** strict 校验通过，根目录 **10 项**及语言目录合计 **9 项**归档任务完成检查通过。**189 篇** Markdown 的 **926 个**本地文件链接无缺失；`git diff --check` 和 `check-release.py --tag v0.1.0` 通过，四层均无活动 change。

## Timeline 分支、rewind 与上下文索引（2026-10-27）

[add-timeline-branch-rewind](../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md) 及三个原生实现 change 已完成实现、交叉对抗审查、共同验收和归档。interactive/workflow 在同一 JSONL 保存分支，通过安全边界原子切换；新分支等待新输入或显式 workflow continuation。旧输入、工具事实、历史页和 SSE 保留原边界，压缩不改写前驱或原消息；共享索引支持固定范围及稀疏来源读取。

| 实现 | 最终原生回归 | 实际分发包消费 |
|---|---|---|
| TypeScript | `npm test` **242/242**、类型检查通过 | tarball 源码外消费者 **1/1**，包括严格消费者类型、默认无 MCP/按需 MCP、workflow rewind/续行及继承原事实 |
| Python | pytest **209 项**通过 | 实际 sdist→wheel，默认及 MCP extra 均在源码外新 venv 安装；公开分支、旧页、回执重试、重开及原 workflow 流程通过 |
| Rust | 默认 **115 项**／MCP **120 项**（含 3 项 doctest），examples/fmt 通过 | 实际 crate 源码外消费者默认 **3 项**／MCP **4 项**，包括公开 rewind、新后缀、固定旧游标和重开 |

三位 GPT-6.1 Sol agent 分别实现并交叉审查，父代理独立驱动真实服务和复核持久边界。修复了 notes 右边界与重复播放、旧输入及 HTTP 前置 current 授权污染、rewind 目标 read 门、跨 session 点碰撞、损坏 point/回执冷重放、Python 隐式 resume，以及 Rust 等待 future 被丢弃后的原子发布问题。最终实际 HTTP 反例验证旧 prefix 输入/历史/SSE及旧 requestId 重试可读，失权 suffix/current 仍拒绝；详见[审查记录](native-sdk-audit.md#timeline-分支rewind-与上下文索引复核2026-10-27)。

最终同轮 [HTTP](../scripts/check-http-contract.py) **13 组**、[workflow](../scripts/check-workflow-contract.py) **15 组**、[timeline](../scripts/check-timeline-contract.py) **4 组**三语言一致。timeline 覆盖 A3/A4/B4、再次分叉、并发 CAS、原回执、foreign point、旧 SSE/分页、取消及队列收尾、父 checkpoint 与继承事实、滚动压缩后分叉并再次压缩，以及真实 SIGKILL 后恢复。对比实际模型 payload、调用次数和原始内容，未以消息数量替代语义检查。

索引测试另验证原始链展开 oracle、热读/冷重建、共享末块、空分叉、同 root 不同采用状态和失败候选不发布。TypeScript 在 8192 条消息上读取 4 条末页正文且访问少于 25 个索引节点；Python 在 5000 条历史上构造压缩投影最多读 10 条正文、滚动范围选择最多读 6 条；Rust 在 16384 条消息上定位四条尾部或一条稀疏输入均少于 40 个索引节点。具体访问/分配方法见各语言验收文档；这些不是整体提交或冷启动性能承诺。

整体、三语言包和七项共同 schema 保持初始 **0.1.0**。`dist/sdk/` 四个最新分发包的 **76 个**运行时/构建文件与最终源码逐字节一致；未发布到 registry。联测后 `cargo clean` 清理本项目 **4.5 GiB**，保留 Cargo.lock、分发包与全局缓存。旧内部日志不自动迁移，原数据卷离线保留。

归档新增根 capability `timeline-branches`，合并根 **14 项新增、4 项修订** requirement 及三语言原生约束。当前根/语言规格 **11/11** strict 通过；加上三个 active change 共 **14/14** 通过。根 **11 项**、三语言合计 **12 项**历史归档任务检查通过；Luna 只读检查 **231 篇**文档的 **1087 条**本地文件链接无缺失。版本/schema 检查及 `git diff --check` 通过，CI 已接入 timeline 对照，未宣称远端 CI 已运行。

上轮将 [D-J01](../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md) 独立拆出，没有在 timeline change 中优化整份候选或完整 Journal 校验；后续实施见下一节。provider/model 身份和 token/cache 统计两个 change 仍只交付设计/spec。验收范围为受控模型/native/MCP、本地故障注入与进程 SIGKILL，没有新增真实 provider、业务 MCP、IAM、Docker 或主机断电验证。

## D-J01：Journal 候选与校验优化（2026-10-27）

先以 `148ac13` 保存模型身份/用量设计、以 `5e979ff` 提交 timeline 实现，再独立处理 D-J01。根 change 及三语言原生 change 已在对抗验证通过后归档，合并四项新增、三项修订 requirement；公开 API、HTTP/SSE、错误、授权、停止与恢复合同保持一致。

| 实现 | 优化与保留成本 | 最终验证 |
|---|---|---|
| TypeScript | 共享 RecordTree 候选，按依赖重查受影响约束；发布后释放旧校验计划。64 轮样本的旧 attempt 更新读取 16 次、正文 0 次；有效/物理依赖边均为 808。cold 仍完整重放。 | 249/249、类型检查；源码外 tarball 1/1，含按需 MCP |
| Python | 共享 treap/root 与有序序列；显式可变引用反查、缺失键依赖和消息归属。1024 消息/请求样本 full 读取 524801 次、无关小写集 2 次；仍验证当前及受影响历史。 | 229 项；实际 sdist→wheel 默认/MCP 源码外消费通过 |
| Rust | 写集检查与风险字段 full 回退；无关更新不复制 timeline 索引。2048 消息样本 full 克隆 34816 次正文、小写集 0 次；主 BTreeMap 及相关索引首写仍 O(N)。 | 默认 122/MCP 127，examples/fmt；crate 源码外消费默认 3/MCP 4 |

上述计数是各语言原生受控样本，规模和工作负载不同，不用于比较语言优劣。方法、热提交和 cold 墙钟分别见 [TypeScript](../typescript/docs/journal-candidate-validation.md)、[Python](../python/docs/journal-candidate-validation.md)、[Rust](../rust/docs/journal-candidate-validation.md)。它们不代表全部提交的复杂度或磁盘吞吐。

三位 GPT-6.1 Sol agent 并行实现并交叉审查，父代理独立复核。修复了缺失键失效、合法空终态在发布后异常、派生分组墓碑、反向失效边积累及旧 head 留存校验计划。完整校验与独立物化/文件重建仍作为 oracle；新旧快照、半行、完整行丢回执、取消/close 与旧引用破坏均有反例，详见[审查记录](native-sdk-audit.md#d-j01候选与校验优化复核2026-10-27)。

共同 HTTP **13**、workflow **15**、timeline **4**、Journal **6** 组全部通过；三语言同轮检查后，TypeScript 最后收紧计划生命周期，又独立复跑四个共同脚本。Journal 检查复用真实服务，完整损坏行在启动拒绝且不派发模型，半行修复保留两个分支及原回执。CI 已加入该脚本，未宣称远端 CI 已运行。

四个最新分发包的 **81 个**运行时/构建文件与最终源码逐字节一致；整体、三语言包与七项 schema 仍为 **0.1.0**，未向 registry 发布。`cargo clean` 清理本项目 **4.7 GiB**，保留锁文件、分发包及全局缓存。

Python 原有同值旧 node 重绑定冻结版本的问题单列 [D-J02](../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md)，本轮只登记，未实施。两项 provider/model 与 token/cache change 同样保持设计状态；未扩大真实 provider、业务 MCP、IAM 或主机断电验收范围。

归档后根与三语言 current specs 及保留的设计 change 共 **14/14** strict 校验通过。Luna 独立核对 **246 篇**文档的 **1096 个**本地文件链接，未发现缺失；四个 D-J01 archive tasks 无未完成项。版本/schema 检查与 `git diff --check` 通过。

## D-J02：旧节点的冻结身份（2026-10-27）

基于 `a650328` 独立处理旧 node 再次写入导致的快照重绑定。[Python](../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md) 与 [Rust](../rust/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md) 两个原生 change 已在三语言核对、对抗验证通过后归档，各新增一项 native-runtime requirement。共同功能、接口及冻结语义沿用既有 timeline 合同。

| 实现 | 处理方式 | 最终证据 |
|---|---|---|
| Python | 在完整校验、写集校验及逐批冷重建共用的准备入口拒绝已提交 node，包括同值；生产改动 2 行。 | 修前 8 项红测，新增 23 项、全量 **252 项**通过；实际 sdist→wheel 默认/MCP 源码外消费通过 |
| Rust | 已有 node 不重建 path/resources，保留首次授权参数；不同值仍由原校验拒绝。 | 默认 **124**／MCP **129**，examples/fmt；实际 crate 默认 **3**／MCP **4**消费者通过 |
| TypeScript | 原 head 唯一性规则已在候选派生前拒绝重复身份；只增加验证。 | 热/完整校验及真实冷日志碰撞反例，相关 **53**、全量 **251**、类型检查通过；未重复执行未变运行时产物消费者 |

三位 GPT-6.1 Sol agent 分语言处理，Python、TypeScript 作者分别复核对方及 Rust 修复，父代理检查准备/发布/重放路径。反例比较实际旧 payload、摘要来源、资源参数和 root 身份，覆盖同值/不同值 node、同批新旧事实、失败不发布、半行/完整行丢回执、后继继承、rewind、显式恢复及独立冷重建。共同 HTTP **13**、workflow **15**、timeline **4**、Journal **6** 组三语言一致；详见[审查记录](native-sdk-audit.md#d-j02旧节点的冻结身份复核2026-10-27)。

TypeScript 既有 loop HTTP 测试有一次立即读取到 working 的瞬态失败；独立 **3/3** 和随后未改代码的全量 **251/251** 通过，未修改其等待、未确定根因，也不将其算作本轮修复。复现与日志边界见 [TS 记录](../typescript/docs/timeline-branches.md)。

审查发现的不含旧 node 改写的 Rust [D-J03 摘要记录冻结](../rust/openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md)和 Python [D-J04 固定 head 来源定位](../python/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md)仅登记设计，未实施、未归档。D-J02 关闭的是节点重绑定路径，不表示所有冻结约束已无缺口；provider/model 与 token/cache 两个 change 继续只保留设计。

本轮刷新 Python/Rust 分发包，四个 SDK 归档的 **81 个**运行时/构建文件与最终源码逐字节一致；整体、包及七项 schema 保持 **0.1.0**，未发布到 registry。联测结束后 `cargo clean` 清理项目 **4.5 GiB**，保留锁文件、分发包和全局缓存。验证为受控模型、本地故障与进程 SIGKILL，未扩展真实 provider/IAM/远端业务 MCP 或断电验收。

归档后 current specs 及保留设计共 **15/15** strict 通过。Luna 独立核对 **258 篇**文档的 **1142 个**本地文件目标，未发现缺失；两个 D-J02 archive tasks 均完成，D-J03/D-J04 的实现与验收任务继续待办。版本/schema 与差异格式检查通过。

## D-J03 / D-J04：摘要采用与来源冻结（2026-10-27）

以 `3975c40` 为基线独立实施两项债务。核对确认 Python/Rust 都存在两类问题，因此各语言分别维护 [D-J03](../rust/openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md) 和 [D-J04](../python/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md) 原生 change；四份 change 已分别完成实现、对抗验证、共同核对并归档，各新增一项原生 requirement。共同接口、schema 和冻结合同沿用既有 timeline 规格。

| 实现 | 改动与对抗覆盖 | 最终验证 |
|---|---|---|
| Python | 两阶段摘要全 JSON 冻结；按不可变版本定位输入和调用来源；拒绝 turn alias、已绑定身份改写及缺失 head。覆盖固定 head/no-head、旧 View/Records、候选 head、摘要/附件、同批/兄弟分支及追加失败。 | 新增 **71**、全量 **323**；实际 sdist→wheel 默认/MCP 源码外消费通过 |
| Rust | 摘要首次只允许原样补 replacement；固定已绑定 turn 的输入身份，以前一提交及候选索引核对归属。同值、首次采用、queued 首次绑定、正常 parsed/终态更新仍允许。 | 默认 **127**／MCP **132**，examples/fmt；实际 crate 默认 **3**／MCP **4**消费者通过 |
| TypeScript | 原有不可变快照、摘要冻结与输入归属约束满足同一边界，只补生产 Journal full/hot/cold 验证。 | 相关 **55**、全量 **253**、类型检查通过；未重复执行未变运行时产物消费者 |

三位 GPT-6.1 Sol agent 并行实现与交叉审查，父代理独立复现无 head 的摘要重指和同正文来源 alias。审查修复了 Python 字典比较把数字/布尔值视同值的绕过，并保持工具调用二元组身份的区分能力；没有新增持久账本、来源副本或产品开关。具体原生机制及完整命令见 [Python](../python/docs/validation.md)、[Rust](../rust/docs/development.md) 与 [TS](../typescript/docs/timeline-branches.md)，审查边界见[对抗记录](native-sdk-audit.md#d-j03--d-j04摘要与来源冻结复核2026-10-27)。

原生测试比较实际 payload、来源 requestId/submissionId、原 call/附件引用与旧快照，不以相同正文或消息数量代表冻结。覆盖字段修改/删除、类型变化、同批 alias、无来源、合法首次采用、滚动摘要/分叉、完整坏中间行后还原、半行/完整行丢回执及重复取消/close。独立冷重建按完整批次拒绝损坏，不使用候选缓存充当 oracle。

最终共同 HTTP **13**、workflow **15**、timeline **4**、Journal **8** 组三语言一致，共 **40 项**。Journal 新增两项真实持久反例：将旧 span 重指到另一已保存摘要、同正文但新输入身份复用旧 turn；服务启动均返回 corrupt-session 且不派发模型，半行恢复仍保持旧/新分支及原回执。

刷新 Python/Rust 分发包后，四个 SDK 归档的 **81 个**运行时/构建文件与最终源码逐字节一致；整体、三语言包及七项 schema 仍为 **0.1.0**，未向 registry 发布。共同联测后 `cargo clean` 清理项目 **3.1 GiB**，保留锁文件、分发包及全局缓存。验收为受控模型、本地故障与进程 SIGKILL，没有扩大到真实 provider/IAM/远端业务 MCP 或主机断电。两项 provider/model 与 token/cache change 继续仅保留设计。

归档后 current specs 与两项保留设计共 **13/13** strict 通过。Luna 独立核对 **266 篇**文档的 **1180 个**本地文件目标，未发现缺失；四份 archive tasks 全部完成，语言层无活动 change。版本/schema 检查与差异格式检查通过。


## Provider/model 与 token/cache 统计（2026-10-27）

以 `e27bccc` 为基线，按依赖先实现 [use-provider-model-identity](../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)，再实现 [add-token-cache-statistics](../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。根共同合同和三语言各自的两项原生 change 在最终对抗验收后归档；不是将设计任务追认为实现证据。

| 实现 | 原生机制与边界 | 最终验证 |
|---|---|---|
| TypeScript | providers/完整字符串 model；原 request 冻结；写集派生共享物理事实索引，与 Journal State 一起发布；Promise 授权前固定快照。 | **270/270**、类型检查；实际 tarball 源码外默认/MCP 消费 **1/1** |
| Python | 单 asyncio 所有权；完整物理 Records 快照；复用 treap 请求引用索引；线程追加完成与事件循环发布保持原边界。 | **369/369**、generation 示例；实际 sdist→wheel 源码外默认/MCP 消费均通过 |
| Rust | 复用 Attempt 与 Records/Arc；checked_add 及安全整数；完整原请求身份校验，不忽略尚无 attempt 的损坏请求。 | 默认 **142** / MCP **147**（均含 3 doctest）、examples/fmt；实际 crate 源码外默认 **3** / MCP **4** 消费通过 |

三语言统一使用 providerId/modelId 选择、授权和统计，wireModelId 只控制传输。最终值逐字段确认，累计快照按字段覆盖；无值确认、未知字段、最终冲突和非法整数整批拒绝。模型、owner、purpose 与 summaryFor 随请求冻结。缓存分项不重复加到总量，命中率同时返回实际样本和覆盖率；未知缓存与明确零保持区别。

三位 GPT-6.1 Sol agent 按语言实现并交叉审查，父级独立核对协议依据、原请求归属与共同结果。补齐了缺 requestRef、新旧确认冲突、仅确认无 usage、provider 前缀不符、撤权/close 交付竞争和损坏协议帧计量差异等反例。真实 loop 两轮同名调查、摘要归属、重试与取消、丢回执、半行及冻结旧分支均有原生验证；详见[审查记录](native-sdk-audit.md#providermodel-与-tokencache-复核2026-10-27)。

最终同一隔离源码下，HTTP **15**、workflow **15**、timeline **4**、Journal **8**、新模型/用量 **23** 组共同对照全部通过，共 **65 项**。新 fixture 比较完整公开 totals/byModel/byPurpose、授权 key、wire 名、原输入范围、无目录冷打开与原文件字节不变。真实 HTTP/SIGKILL 对照新增恢复后未知 attempt；timeline 另检查 rewind 保留全物理分支消耗、workflow 继承不重复记账、滚动摘要和 overflow 后未知计量。65 项属于受控模型/本地服务，不是新增真实 provider、IAM、远端业务 MCP 或断电证据。

原目录在收尾时被另一任务并行写入 delegation，因此将本次交付隔离到 `codex/model-identity-usage` 工作树，剥离该功能后重新完成三语言回归、消费及共同对照。原目录的并行代码、演示文档和用户改动均未纳入本次提交。

整体、三语言包与九项共同 schema 保持首次正式发布前的 **0.1.0**。旧 endpoint 配置及 usageFinal 日志离线保留，切换到 providers、完整 key 和 finalFields 后使用新数据目录，不自动迁移或猜测身份。KV cache 指供应商报告的缓存 token；费用、物理显存、跨 session report 与新模型协议未进入本次交付。实际包保留在隔离树的 dist/sdk，未发布到 registry；四个分发包的 86 个运行时/构建文件与最终源码逐字节一致；归档后的规格、链接与磁盘清理结果见本节收尾。

归档后 current specs **13/13** strict 通过，八份 tasks 均完成且无活动 change。Luna 只读核对归档、schema 与本地链接；292 篇 Markdown 无缺失文件目标，九项 schema 与三语言 manifest/锁文件保持 0.1.0 映射一致，`git diff --check` 通过。最终 `cargo clean` 仅清理隔离树 target，释放 **3.9 GiB**，保留锁文件、四个分发包及全局缓存；原目录的并行 target 未动。


## main：模型用量与委派集成（2026-10-27）

原目录待提交的任务文件先保存为 `ef00e789`（`codex/delegation-integration-snapshot`），main 快进合入 `b99968f`，再从共同基线 `e27bccc` 合并 delegation。保留双方原验收记录，未把并行工作中的早期 model/usage 副本覆盖到已验收实现；内部源引用、请求必需身份、provider 前缀、逐字段最终值及只读快照约束仍在。

[本轮 change](../openspec/changes/archive/2026-10-27-integrate-delegation-usage/proposal.md) 明确了组合行为：ask 用目标模型、按发送方计量；输入包含原 submission 的 child turn；workflow/loop 公开根调查统计监督子树，内部 child key 或生命周期 ID 不能作为统计别名。修复 Python rewind 到初始点时父项没有 turn 导致的损坏误报。三语言分别核对后续输入、冻结旧 child、summary/ask、scope 404、撤权与冷打开；没有增加持久累计账本或新查询维度。

| 实现 | 最终回归 | 分发产物消费 |
|---|---|---|
| TypeScript | **284/284**、类型检查 | 实际 tarball **1/1**，含默认无 MCP、显式 MCP及委派用量 |
| Python | **387/387** | 实际 sdist→wheel 默认/MCP 均通过，含新版公开 runner |
| Rust | 默认 **156** / MCP **161**，examples/fmt | 实际 crate 源码外默认 **4** / MCP **5** 通过 |

父级用最终三语言二进制及源码独立运行 HTTP **15**、workflow **15**、timeline **4**、Journal **8**、model-usage **23**，以及新增两种模式的 delegation/usage 对照，共 **67** 项。新 runner 给每次真实调用报告 7/3/2 最终计量，核对同 wire 两个 selected key、child 两次加 ask 一次的 worker 计量、ask 用途、父树和输入总量、缓存比例、无目录冷开及文件字节不变；父 observe 调度次数由实际调用数核对，不伪设固定模型次数。

原用户演示文档、图片删除、docs.zip 与 .playwright 等 **46 条路径**逐一按 SHA256/缺失状态复核保持原样，不纳入本次提交。所有包/schema 保持初始 **0.1.0**，共同 schema 合计十项。验证为受控模型/本地故障及实际包消费，不新增真实 provider/IAM/远端业务 MCP/断电证据。父子权限、IDLE 唤醒与取消/恢复的另一轮已授权独立审计由并行任务接续，独立问题不混入本次合并提交；Rust target 留给该任务复测并最终清理。

本轮收尾：四个实际分发包的 **89 个**运行时/构建文件与最终源码逐字节一致；归档后 current specs **14/14** strict、十项 schema/包锁映射、本地文档链接及 diff 检查通过。新的集成 change 按实际验收归档，历史 model/usage 八份归档及 delegation 归档均保留。

## 委派权限、IDLE 与取消恢复复审（2026-10-27）

[本轮审计](../openspec/changes/archive/2026-10-27-harden-conversation-delegation/proposal.md)在集成提交后独立进行，先更新根合同，再同步三语言。修复创建 material 丢失工具来源、异步授权后仍接纳 send、ask 被目标后续证据污染、Python 消费未经本次授权的新消息，以及 Python/Rust 将未读取的父/兄弟证据带入子项执行授权的问题。材料来源随现有 conversation 冻结，系统副作用提交前重验工具授权；生命周期摘要与 send 不要求读取目标历史。

三语言统一闭合快照来源、接收模型的当前读取权限、观测 reason 与原 turn 期限。Python 父级收尾等待 child job 清理；局部取消同时终结所属未完成 request，保留已保存结果。确定性测试验证监听登记前后完成、低权限向父级汇报、真实兄弟及上一 submission 的控制拒绝、出生上限与来源恢复、撤权时不投递、取消后重开不重新采用或采样已完成子项。既有单许可、迟到非合作工具、局部失败与显式恢复测试继续通过。

| 实现 | 全量回归 | 实际源码外包消费 |
|---|---|---|
| TypeScript | **296/296**，其中新增审计 **12** 项 | npm tarball **1/1**，默认无 MCP 与显式 MCP |
| Python | **393/393**，委派专项 **22** 项 | sdist→wheel 默认及 MCP 均通过 |
| Rust | 默认 **159/159**，MCP **164/164**，委派专项 **16** 项 | crate consumer 默认 **4/4**，MCP **5/5** |

根共同对照 **69** 组全部通过：HTTP/SSE/取消/SIGKILL **15**、workflow **15**、timeline **4**、Journal 恢复/损坏 **8**、model/usage **23**、delegation **4**。新增的 workflow/interactive audit runner 通过公开 SDK 证明空观测的 snapshot/completed、窄创建明确拒绝且无子采样、宽子项 send 接纳和独立 ask；原两个并行委派/用量场景继续通过。语言内部记录形状未要求相同。

审计 change 已归档；根与三语言 current specs、初始 0.1.0 的十项 schema/包锁映射及差异检查通过。本轮为受控协议与故障测试、真实本地包消费，没有新增真实 provider/IAM/远端业务 MCP 联调。最后清理本项目 Rust target，保留 Cargo.lock 与全局缓存；用户演示文档、图片删除、docs.zip 和 .playwright-mcp 等无关改动未纳入提交。


## SDK 补充审查修复（2026-10-30）

[repair-sdk-read-lifecycle](../openspec/changes/archive/2026-10-30-repair-sdk-read-lifecycle/proposal.md) 修复恢复/删除竞争、interactive child 事实 scope、删除后旧事实句柄、请求基础授权顺序，以及workflow事实身份。TypeScript **375/375** 与类型检查、Python **476/476**、Rust 默认/MCP全量与examples/fmt通过；实际 npm tarball、sdist→wheel默认/MCP、crate默认/MCP源码外消费通过。

根 HTTP **15**、workflow **15**、delegation **4**、session-management **11**、context **9**、activity **8**，共 **62** 项三语言对照通过。删除/授权等待/同ID重建、空页/inline/artifact、child自身turn与新输入隔离、二次coldrecover均有正常原生回归。R05仅在基础read完全拒绝时统一存在性响应；基础read允许后的原请求来源授权仍保留403/503和未知404。

R02的独立[响应持久表示change](../openspec/changes/archive/2026-10-30-deduplicate-model-response-storage/proposal.md)随后完成。canonical blocks保存为不可变artifact，Journal在物理编码/冷还原边界消去响应、历史、终态及已知snapshot副本；内存完整结构、原请求身份、public DTO与所有上限保持。TypeScript补齐loop前缀及旧turn快照，Rust补齐timeline-node/safe-point嵌套副本；未知业务readOutput变换不以模型字符串代换。缺失/损坏body及冲突引用拒绝，本地body写失败保存storage-failed attempt和失败终态，无网络重试伪装或额外模型采样。

| 实现 | 最终原生回归 | 源码外实际分发消费 |
|---|---|---|
| TypeScript | **380/380**、类型检查 | npm tarball **1/1**，默认无MCP及显式MCP |
| Python | **480/480** | 实际sdist→wheel默认/MCP均通过 |
| Rust | 默认 **217**／MCP **222**、examples/fmt | 实际crate默认/MCP均通过 |

根最终HTTP **15**、workflow **15**、timeline **4**、Journal **8**、model/usage **23**、delegation **4**、configuration **3**、storage-ownership **7**、rebind **10**、activity **8**、reasoning **10**、context **9**、session-management **11**、conversation-wait **9**、large-response **7**，共 **143** 项三语言对照通过。最后TypeScript将旧turn对应input改为直接定位后，完整原生/包消费/大正文，以及HTTP/workflow/timeline/Journal单语言另行复验通过。新增大正文fixture通过真实本机HTTP/SSE核对300KB、500KB、转义/交错reasoning、原response/output/messages、冷读、冻结head与下一轮wire；物理Journal不保留完整ASCII正文且每批不超过1MiB。

四个归档共 **105** 个运行时与类型源码文件逐字节匹配最终源码（npm 44、sdist 19、wheel 19、crate 23）。整体、三语言包和11项schema仍为首次正式发布前 **0.1.0**。共同验收后cargo clean清理本项目target **6.8GiB**，保留Cargo.lock、dist/sdk与全局缓存。修复前源码快照和反例保留在[审查目录](reviews/sdk-updates/README.md)，没有重写历史证据。验证为受控provider、本地故障、SIGKILL与实际包消费，未扩大为真实provider/IAM/远端业务MCP或断电证据。


### 修复后追审补记

[第二轮追审](reviews/sdk-repair-followup/README.md)确认了2项P1：TypeScript/Python旧recover会恢复同ID重建的新对象；工具arguments未随正文编码消重，合法工具响应仍会超Journal合批上限，三语言临界点不同。追审阶段保留公开API反例、当时源码摘要与输出，没有修改实现，也不改写上面的历史通过记录。

随后分别完成[bind-recovery-snapshot-identity](../openspec/changes/archive/2026-10-30-bind-recovery-snapshot-identity/proposal.md)和[persist-tool-arguments-once](../openspec/changes/archive/2026-10-30-persist-tool-arguments-once/proposal.md)。恢复扫描固定已初始化的原对象；删除与同ID重建不会将旧recover绑定到新会话，明确新resume仍可继续。创建、冷加载、删除与扫描在结构边界内协作，授权等待和任务关闭在边界外执行。

canonical响应artifact扩展为有序blocks及原toolCalls，纯工具响应也保存；assistant和call从原responseRef/provider ID还原参数，不重复写入批次。prepared是独立的解析快照，大值复用artifact及事实分片，不在恢复时重parse；超既有maxArtifactBytes统一返回tool-arguments-too-large/not-executed，写文件失败为storage-failed/not-executed。原始调用、parsed快照及引用不可改写，缺失来源或冲突的内联内容拒绝。Journal 1MiB与默认wire 512KiB上限均保持。

| 实现 | 本轮最终原生验证 | 实际分发消费 |
|---|---|---|
| TypeScript | **387/387**、类型检查 | npm tarball默认及显式MCP通过 |
| Python | **487/487** | sdist→wheel默认/MCP串行通过 |
| Rust | 默认/MCP全量、examples/fmt通过 | 实际crate解包默认/MCP通过，含恢复身份与工具参数公开回归 |

最终16组 **152** 项三语言共同对照通过：此前143项全部复验，再加工具参数 **9** 项。新增真实HTTP/SSE夹具验证48KB输入、200/490/520KB参数、转义与多调用、原始参数空白和provider ID、冷读、冻结payload、工具回执后SIGKILL；所有Journal行仍不超过1MiB。原生另覆盖1.1MiB解析结果、parse一次、prepared文件失败/超限及tool result已保存但batch未提交的窗口。正文部分result/final行、取消和close四个探针在最终TS dist上复验通过。

dist/sdk四个归档的 **105** 个源码文件逐字节匹配最终工作区（npm44、sdist19、wheel19、crate23，含包内Rust测试模块）。版本和11项共同schema仍为 **0.1.0**。验收后cargo clean清理本项目target **8.3GiB**，保留Cargo.lock、分发产物与全局缓存。两项P1已闭环，原始审查manifest与输出保持历史证据；验证范围仍为受控provider、本地IO故障、SIGKILL与实际包消费。

## 已知边界与未实现(2026-11-10,四模型交叉审视定档)

档位定义:P0=根合同已要求未实现(不改即违约);P1=高频用户价值,场景驱动排期;P2=按需/平台化;P3=远期登记。P0 组由 [close-contract-gaps](../openspec/changes/close-contract-gaps/proposal.md) 收敛;其余登记不实现,出现真实场景再立项。

### P0(合同缺口,close-contract-gaps 收敛中;sol 全量审计 2026-11-10 坐实 17 族)

已亲核条款(四模型仲裁+原文核验):

| 项 | 条款出处 | 状态 |
|---|---|---|
| 会话管理面 open/metadata/list/delete | session-service 四条 Requirement(创建打开恢复各自明确/Session metadata 原子创建与读取/授权的 Session 列举/仅删除静止 Session) | ✅ 三语言交付(各 12 项 Scenario 测试,父代终验全量绿) |
| 实现指纹与显式 rebind | session-service「Session 实现依赖和显式重绑定」 | ✅ 三语言交付(各 10 项 Scenario 测试,availableHash 输入集一致;动作词表已扩 delete/configure) |
| MCP 双路注册 | tool-conversations「全局注册与分层工具选择」+ 刷新跟随三 Scenario | ✅ Python/TS 交付(各 16 项);Rust 在途 |

审计坐实(条款判定源自 sol 逐 Requirement 审计,实现任务派发时逐项先验原文):

已交付(批一):安全点 `branchId/commitSeq` 三语言、Rust `capabilities.rewind`、generation 登记后重授权三语言、装配深冻结(Python/TS;Rust 按所有权满足)、工具执行上下文三字段三语言。

仍缺:配置/技能运行时选择(GET/PUT+skills+受限默认选择,interactive 引用悬空);blocked 检查点显式续行;输入树共享额度;loop 首次接纳前停止+会话级停止回执;中断摘要续做;endpoint/child 压缩的 TS 镜像(Python/Rust 触发已交付);后续轮次停止说明投影;工具声明上限/继承;停止回执 details;loop 有限轮预算;委派族四项(出生授权/材料来源/消息唤醒/ask 扣额)。误报排除 1:S7 原身份恢复累计已满足其自身条款。

> **上段「仍缺」是 2026-11-10 审计当时的快照，已过时。** 该清单即 `close-contract-gaps` 收敛的 17 族 P0；全部已按「Python 先行 → TS/Rust 镜像」逐项交付并归档（2026-11-11）。当前状态见[归档 tasks](../openspec/changes/archive/2026-11-11-close-contract-gaps/tasks.md) 的逐语言状态表与门禁结论；不要据上段判断今天仍有缺口。

### P1(登记,场景驱动)

answer 自动重试(attempt 序号前向合同已就绪);headroom/keepRecent 可配置(当前固定 H=0、近期原文至少 B/4);全局许可池/跨会话限流;capabilities 声明位补全;诊断回调/导出。

> **两条已交付、不再属 P1**:「中断摘要恢复续做」已由三语交付(Python D9 后半、TS `session/session.ts`、Rust `compaction::resume_interrupted` + `tests/summary_resume.rs`);「endpoint 超限压缩的 TS 镜像」已随 `close-contract-gaps` 交付(TS `core/execution/compaction.ts` 的 endpoint `context-overflow` 与本地预算共用一次机会)。

### P2(按需/平台化)

全卷扫描式恢复;预算校正(headroom 固定 0,无 usage 校正);动态材料 Hook(source_refs 部分已交付);协议扩展 beyond ChatCompletions;跨会话报表;会话管理面的跨进程 registry 扩展(单进程卷独占为当前边界)。

> `assembly` L0–L3 分层经两轮独立架构评审（grok / gpt-6.1-sol）判定不予立项：L0/L1 已物理存在于持久历史第 0 条消息，L2 模型可见时间与冻结 payload 的跨请求前缀稳定相矛盾，`sections` 的输入签名覆盖不了停止说明与协调工具。评估记录见 `openspec/changes/close-contract-gaps/tasks.md`。上下文组装现行位置是各语言的 `context/messages`（`messages.py`/`messages.ts`/`messages.rs`）。

### P3(远期登记)

同轮中断注入;权限分类模型;反馈审批发布。

### 边界说明

HTTP/SSE 交付、认证与部署生命周期归宿主:根 spec 只以原生语义表述合同(观察用观察流、读取用读取入口、错误面用 `result.error`),不再登记 HTTP 路径、SSE 事件或状态码条款;相应传输映射作为参考收在[参考交付层](design/delivery-reference.md),不构成 SDK 验收门。历史上以 HTTP 命名的验收条目与测试文件按当时记录保留,只说明当时的适配层证据,不表示 SDK 提供 http 能力。D-b 循环合并属重构另评,不计能力缺口;全部验证为受控协议+真实 Journal+本地分发消费,真实 provider/外部 IAM 联调由使用方覆盖。
