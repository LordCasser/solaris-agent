# Tasks

按 proposal 特性队列推进;每项含三语言子项,Python 先行。

## F12 权限完整化（2026-11-09，已验收 `9925501`）

F11 以 `9c0f0bb` 独立提交后按队列进入 F12。三语言授权面只读盘点先行，[F12设计与裁定](design-f12-auth.md) 固化：动作词汇表 `{create,submit,read,execute,cancel,rewind}`（登记根 session-service 合同）、新 ID 接纳四入口共用 `submit` 门、`whenIdle` 入口 read、`recover` 续行门（优先序 1-3 收尾任何裁决下执行）、模型派发前对同一冻结 History 的材料窗口复核；rewind 动作三语言一致与材料权既有分工两项盘点裁决记录在案。sol（gpt-6.1-sol）关键架构审视提出四项阻断（词表须根合同登记、continuation/interrupt_and_send 旁路、零写入违优先序、派发前材料窗口）与两项 F11 非阻断，全部采纳并修订设计后实施。

- [x] 动作词汇表根合同登记：session-service「可信归属与当前授权」补六动作与三态裁决语义，三语言 README 的 Access 说明随实现同步。
- [x] Python 先行（含 sol 修订）：`submit` 门四入口（普通/steer、continuation 新 ID、interrupt_and_send 新输入——拒绝零接纳零停止、非法 ID 先过门、空闲退化双记 submit 固化）、`whenIdle` read 三态、`recover` 三段式（settle 收尾→execute 门→resume，`_recovering` 被拒不消费）、round 派发前 `history.recheck` 窗口（deny→failed、unknown→blocked、provider 零调用、压缩轮恰一次）；`test_auth_surface.py` 10 项＋`test_dispatch_material_window.py` 5 项，父代亲跑全量 **1159/0**。
- [x] F11 遗留修复（sol 非阻断）：Python ActivityWatch 材料计数整组释放归零（260 通知×4KiB 累计越界先红、归零后绿；TS 基准对齐；Rust 按交付计量无同缺陷）。
- [x] TypeScript 镜像（coder）：四门＋D4 窗口（dispatch recheck 钩子＋两轮次复用冻结 History）＋recover 三段式；交互轮 execute 检查改为每轮派发位（对齐 Python round，拒绝终态语义不变）；`auth-surface.test.ts` 15 项，父代亲跑 **2096/2096**（一次 stopped-attempt-usage 负载偶发重跑干净）。
- [x] Rust 镜像（coder）：四门＋D4 窗口（interactive/investigation 两轮次共享原语同位复核）＋recover 三段式（Resume 枚举门后 run，loop 空闲跳过属续行）；steer 补齐（幂等 replay read 基线已有，新 ID 过门）；`auth_surface.rs` 14 项，父代亲跑全量 **1050/0**＋check 零警告。
- [x] 交叉独立 review×3（glm-5.3-flash）：三语言各携 sol 四阻断项关闭清单核对，全部零阻断；两条非阻断（python/README 缺 F12 段、turn.ts 过时注释）由父代修复，三语言顶层 README 的 F11 状态行同步为已验收终态。
- [x] 源码外实际分发消费与 F12 独立提交 `9925501`：三产物（wheel/tarball/crate 隔离构建）公开入口验证 submit/recover/whenIdle 三门（动作序列恰为词表子集、deny 零写入字节级、recover 收尾照常落盘、冷重开零派发），622 文件 SHA 零差异，证据 `/tmp/solaris-f12-consumers.ueJq3z/`。
- [x] sol（gpt-6.1-sol）交付后终审及五轮修复闭环：终审确认 B1/B2 与两项入口裁定成立，另判定 B3/B4/排队到期裁定三项阻断；经五轮窄修全部关闭——①settle 拆分（纯收尾+期限判定+过期队首纯丢弃入 settle，晋升/驱动/复活移门后）；②workflow/loop 中断输入期限判定（可观察载体为 loop 轮）；③过期挂起 observe 先判期限再判复活、无中断工作早退也执行过期队首清理；④loop 定时器重装移门后（settle 收尾批落盘调度修订不装表，非恢复 cancel 语义不变）；⑤Rust 首次 allow 恢复即经 ScheduleWait 装表。B4 摘要窗口（每 attempt 发送前复核同冻结 History、provider 零调用、压缩轮恰一次）与词表全集断言随第一轮落地。每轮均先红后绿；sol 逐轮关闭复核，最终裁决 **F12 终审验收成立**。父代终验全量 **Python 1168/0（+1616 子例）、TS 2104/2104、Rust --no-fail-fast 1059/0＋check 零警告**；修复以 follow-up 提交保存。

遗留事项收口（2026-11-10，sol 与父代双分析对齐后执行）：①包卫生提交 `2f37a3f`——git 移除 S3 登记的 check2 探测二进制/源码，Cargo.toml 显式 include 白名单并以 `cargo package --list` 验证 247 文件无 check2，TS build 前清理 dist 根治孤儿输出，A10 口径差按已收敛记录（TS ownsCall 沿 child 父链、Rust 调查 turn 绑定父 requestId，内部 turn 记录属语言编码自由）。②TS 公开消息 DTO 对齐——`messageView` 补 assistant `responseRef` 与 `toolCalls` 原样透传（Python/Rust 整体 clone 本已保留），watch 消息事件共用投影自动获得；根 spec「消息分页的公开形状」补携带措辞；真实链路新测试 3 项＋两处旧"私有"预期按裁定更新，父代亲跑 build＋**2107/2107**，独立提交。

## F11 原生只读投影与观察（2026-11-06，已验收 `9c0f0bb`）

S5/S7 分别以 `68c71e6`、`86f5ef1` 完成并提交。用户批准按建议继续 F11 → F12，沿用逐阶段验收后独立提交。[F11职责与增量合同](design-f11-surface.md)先确定用量公开读取，再推进活动、事实与观察；Session 保持唯一 Journal／运行态与观察生命周期所有者，surface 只做纯投影。HTTP/SSE 适配不纳入原生包。

- [x] usage 公开读取：三语言均从固定完整物理快照，按原 owner／已纳入关系选范围、输出三轴聚合，并在交付前后复核当前基础 read、固定主体和生命周期。queued／discarded 空范围，共享 turn 可重叠，rewind 不减消耗；调查恢复换生命周期后仍保留旧根、child、ask、summary 的原费用。Rust 的权威 attempt 裁决已归 records；相关纯投影与真实 Session 定向通过。GLM 独立静态审查主链无阻断，父代已接受此读取增量；尚不代表 F11 阶段完成。
- [x] usage 写侧与一致性：三语言原 attempt 的本地观测在成功／错误／stop-unknown 原批提交，append 成功后才封存、移除；真实拒写保留活跃观测供原终态重试。直接 request 业务拒绝保留协议成功费用且不缓存无效正文。父代 TS 最终 build＋45 项通过，包含 query、损坏优先级及整体 null 未知语义；Python 缺原 input 身份的旧夹具已同步。Luna 独立审查原身份、累计确认、停止／拒写及缓存边界无阻断，独立 Python18项／9子例、Rust13项通过，TS静态审查与父代运行证据分开记录。
- [x] activity：三语言纯投影、Session 固定路径入口及实际工具本地活动登记已接齐，公开 investigationRef→usage、恢复旧身份、冷开零派发及授权重入通过；父代 Python16项／8子例、Rust10项、TS最终build＋75项（含公开18项）通过。独立Luna发现TS将send也列为等待、Rust只将send列为等待的模式分类差异；父代已核真实分流，分别窄修至ask等待、send按实际tool、活动模型优先；TS build36项、Rust activity9项及公开10项通过，原审查者限定复核已关闭该finding，模块文档已同步。无conversation的直接请求保持null；预览生产和观察流仍未接线。
- [x] 工具事实与完整值读取：三语言公开事实页已完成父代及 GLM 独立复核，范围内无待修问题。父代 Python42项／58子例、TS build＋51项、Rust15项公开测试通过；独立 TS27公开＋29纯投影、Rust15公开＋49surface＋5sources＋8history通过。Python 完整值分片父代42项／59子例、相邻88项／97子例通过；TS 分片父代build＋63公开项（含原facts）、相邻170项通过，Rust 父代13值＋15facts通过。三语言值读取父代定向验收及 GLM 独立复核已完成，独立运行 Python37项／41子例、TS63项、Rust28项通过，范围内无待修问题；阶段集成已随 F11 门禁完成（三语言全量与源码外实际分发消费，见门禁行），正文与活动保持隔离，本项收口。
- [x] 输入查询／进度与观察：按[输入读取设计](design-f11-inputs.md)推进；三语言 Journal 原版本读取、初始化原 contentVersion 和纯 InputView 已验收，Rust 原生 request 无 requestRef 字段的正常形状已修正并用实际 build_request 产物回归，父代11项通过。三语言公开 find 均已通过父代及 GLM 独立复核；Rust 父代 find10＋facts15＋value13项通过，独立 find10／pure11／facts15项通过。Python 固定 list 与 TS find 的独立复核已接受；TS 固定 list 经父代 build＋76项（list18／find36／pure22）与独立54项通过，Rust list 已通过父代20项与 GLM 独立20项复核，包含205次真实接纳分页和同 key 恢复后旧 cursor 原材料读取；原 facts helper 未改。三语言 progress 可选声明与 initial writer 已接齐；Rust 将 initial/progress 移至锁外，父代 initial10＋loop停止竞态4项通过，取消在 initial 等待期间先提交时迟到轮零采用，已接纳 active 轮仍由原停止批闭合。Python initial 与显式 save 父代85项／108子例通过；TS initial 与 save 父代 build＋135项通过，保留原资格、checkpoint 版本、真实拒写及旧 loop／continuation／cold。Py/TS 独立 progress 复核已由父代接受，独立 Python20项／51子例、TS build＋91项通过，准确技能交接补核无约束冲突。Rust save 父代44项公开相关＋1项内部同值重写测试通过，coder62项及最终 check --tests 通过；Rust initial/save 独立复核21项通过，父代已接受。Python原input状态观察已接同一注册表和原seq/runtime准备，父代43项／71子例与独立15项及公开同／异参材料反例修后通过；同artifact跨callRef重复decode的预算缺口已用本地parsed对象复用关闭，blocked保持开放、terminal同seq有序result、内部cache不制造progress。其余语言input状态、interactive消息与真实预览已随后续观察增量在三语言全部交付并通过父代验收与交叉独立复核（见观察行），本项随 F11 门禁收口。
- [x] 原请求预算与受控 response／context：原窗口、输入估值、输出预留和 headroom 随冻结请求保存，压缩 replacement 按新 payload 重估；设计见[F11预算依据](design-f11-surface.md#原请求预算的冻结依据)。预算冻结写侧及公开 context 数值读取三语言均已完成父代定向验收：Python reader52项／84子例、TS build＋43项组合、Rust 最终25项组合通过。独立三语言预算复核已接受，Rust 浮点候选被父代及原 reviewer 的实际编译探针否证并撤回；TS 非法 scope 先于关闭的窄修经父代和独立 build＋18项复核关闭。完整 response 设计与存储边界见[原响应设计](design-f11-response.md)：Python codec 父代36项／61子例、ordered blocks 父代58项／61子例，原 HistorySnapshot 来源冻结父代40项／32子例通过；TS codec 父代 build＋96项、Rust codec 父代43项通过。Python Session 同批采用及相邻16文件父代196项／261子例通过；独立 codec/model/采用链37项／140子例通过。独立检出的 `test_cancel` pending-only 旧断言已按及时取消观测结算合同同步，父代及原 reviewer 的取消／计量22项／7子例通过，唯一 finding 已关闭。三语言 ordered blocks 已完成父代验收，TS build＋81项、Rust29项；Python ask 来源冻结父代76项／65子例通过。TS Session 采用经父代 build＋103项、coder20文件333项及独立 build＋85项通过，包含 finishedAt 宿主时钟重入 close 的两个先红后绿回归；Rust 采用父代50项通过，11文件冻结校验一致；独立审查纠正了宿主时钟不可重入的错误前提，确认 ordinary 成功采用缺少 closing 最终资格。窄修在同一 state 锁与 begin_close 裁决先后，generation/main/child/ask 消费拒绝值后退出；真实 finishedAt/close 四例先红后绿，父代27项、独立12项通过，采用范围内已收口。随后独立发现的 generation 采用后终态时钟／输出回调关闭窗口已另修 `publish_terminal_qualified` 最终同锁门；原响应及计量保持，关闭先行时不写 completed／failed／blocked 或发布业务投影，资格错误仍优先。新三关闭窗口先红后绿，generation 旧物理计数夹具已同步为首版冻结与 result 修订、唯一 succeeded 同批的严格断言，父代40项全绿，终态窄修独立28项复核通过，资格错误优先与已采用响应／计量前缀保持。Python 受控 response reader 父代79项／158子例通过，独立原历史／摘要／replacement／ask 材料复核17项／46子例、相关43项／42子例和额外 fork 探针通过；显式 assistant 消息 codec 的真实 Journal、版本、冷重放及损坏拒绝父代36项／129子例通过。Python round 仅在原响应采用后传实际最终 responseRef，工具声明与 workflow／loop 调查纠正保存完整有序 blocks；冻结 request.messages 的原 assistant 引用仅省物理正文，原 CID／index／turn／metadata 与 canonical result 逐值核对。三处旧物理表示夹具同步后父代七文件77项／230子例通过；旧 ask 无来源夹具同步为同代无嵌套引用的完整旧表示，三文件24项／61子例通过，冷开不回填。Python 引用链独立33项／142子例和六个探针通过；其扩展组检出的五个损坏来源夹具前置拒写冲突已单独修订，父代42项／175子例通过，保留读侧缺来源／损坏／无 result 优先级。child 缺 end 纠正已按同一显式引用合同接线，父代55项／35子例通过。TS execution、ask、child 首批来源冻结分别通过 build44项、29项与35项；Rust execution 原 answer／summary／replacement 写侧父代33项通过，child 写侧父代56项、ask 写侧父代37项通过；Rust 完整响应纯投影父代26项通过，公开 reader 与相邻 facts／value 父代46项通过；原 context 冷损坏夹具已分开验证 canonical 打开拒绝与旧无引用逻辑表示的读侧403／503优先，父代预算／context13项通过。Python主turn显式引用codec、普通回答生产者与摘要单份正文已验收，两处旧物理表示夹具同步后，父代16文件197项／348子例通过，独立组合89项／89子例通过。TS 公开 response 已完成父代 build＋162项及独立 build＋82项验收，review 报告误将未跟踪 FactRead 归为 HEAD 已有的证据描述已亲核更正，行为结论不变。Python plain 引入完整 blocks 暴露的摘要重复正文已由 context 单份材料投影和 reader 同规则校验修复，保留原6000窗口、预算与失败用例；workflow／loop 材料预期和主 turn 逻辑／物理断言已同步。Python plain、终态 codec 与摘要链独立89项／89子例已通过，唯一 native spec 旧 blocks 禁令已修正；TS assistant 消息 codec 与旧 opaque 夹具父代 build＋275项及独立 build＋268项和一个探针均通过。TS 摘要单份材料父代 build＋139项、Rust 对应纯规则与实际 reader 组合98项通过，受控历史 fixture 与尚待生产者接线的边界分别记录。三语言其余正文生产引用、watch 与里程碑集成尚待完成。旧物理/来源身份表示的滞后夹具已随后续验证批量同步：Python 四文件 7 处（缓存条目物理省 text、request result 修订双版本）修后父代全量 1132 项／0 失败；TS 构建 helper 签名修复暴露的 12 项 corrupt-session（6 处合成请求缺 historySource、4 处 legacy 夹具就地重写全历史、2 处 failed turn 残留 completed 专用 responseRef）全部按已接受 codec 形状修正，父代 build＋2061 项通过，在途新增断言（ask 采用批 metadata/result/attempt 三方一致等）无一放宽。Rust 侧同族欠账随后暴露并同步：`--no-fail-fast` 定位实际 18 败/7 二进制（ask 来源 5、物理省 text 家族 4、冷开 source-absent 与 session_response 3、progress_save 2、workflow_phase_gate 7 中 6 项为 SERIAL 锁中毒级联），逐项判定全部为夹具滞后、零实现缺陷后按 Python/TS 已修模式修正（物理省略断言加严+逻辑值自 canonical result 读取；legacy 用追加真实修订建模），父代亲跑全量 **1008 项/0 失败**。后续 watch／预览增量落地并经三语言全量与源码外实际分发消费（Rust 最终全量 **1036 项/0 失败**）后，本项随 F11 门禁收口。
- [x] TS 摘要材料／历史身份／冻结 payload 引用：三项已分别通过父代验收，旧第一层显式 ref 的 opaque 夹具同步后，父代最终 build＋398 项全绿。GLM 独立逐份核对冻结增量，亲跑 build＋91 项（摘要6、历史身份6、payload79）通过，限定范围无待修问题；实际 adapter fake-fetch 证明私有 metadata 不入 wire／不增加 E，codec 的300KB单附件与冷重放仍是受控 Journal 证据。共享 tool 声明生产者已接 main／workflow／loop／child 实际 DispatchResult，300KB 单附件和下一实际 wire／E、冷热授权均有真实入口覆盖；旧 fixture 类型及三个断言分别同步后，父代 build＋111 项通过，限定独立 producer review 已完成，亲跑 build＋23 项通过，6生产文件与新测试指纹均匹配，只有 workflow README 随独立归属 metadata 增量同步；范围内无可行动问题。TS workflow／loop 无工具纠正分支随后在原两消息批接入实际采用 text/blocks/ref，父代亲核四文件冻结增量并 build＋123项通过；反馈 user 不携引用，300KB 下一 wire／E、单附件、cold及未采用/真实行上限拒绝均有证据。child纠正随后接实际响应；独立时钟重入探针检出的原停止缺口已由纠正消息所有者补最终working/closing门，门位于原now与invocation qualify之后。父代五目标92项（含原workflow28与invocation33）、独立31项及原public probe红绿对照通过，已接受child生产链；同步cancel／close先行零纠正／反馈／再派发，已采用result与计量保留。主普通回答随后在原完成门内接入assistant/纯completed turn引用，两个旧夹具同步后父代build＋113项、独立main21＋steer12和1个真实queued promotion重入探针全过，已接受该生产链。
- [x] Python 显式冻结 metadata JSON 身份窄修：父代真实 Journal 复现 false/0 导致 warm/cold 值漂移，私有比较区分 boolean/number 后，父代19项／129子例通过。对象键集合、递归数组原序与数值1/1.0同义、完整损坏尾保字节和深层业务 opaque 均保留；独立限定复核4项／6子例已通过，三文件最终指纹匹配；早先 codec review 不覆盖该新反例。
- [x] Rust 原 assistant／冻结 payload codec 与 context 身份：原消息先通过父代52项；nested 接通及两处边界 fixture 同步后，父代 storage46项与 context／摘要／response 联合23项全绿，cargo check --tests 通过。context 先前父代97项覆盖纯映射、真实冻结与读侧；默认 adapter 本地 HTTP 证明 metadata 不入 wire／E 不变。摘要受控历史逐物理 revision 仅补必要 blocks[]，保原6000/200及冻结 E；嵌套 metadata 损坏在 cold open 拒503且字节不变，legacy 深层 opaque 与坏批零发布均保留。实际工具声明生产者现经父代9个集成 target 合计109项＋receipt纯规则2项（合计111项）通过，独立 reviewer 另亲跑7＋2项且十文件冻结指纹一致，范围内无可行动问题。两个受控 seed 已在真实工具 ref 接通后同步，摘要2项和 cargo check --tests 再通过；原模型、producer授权及真实本地 HTTP wire/E 证据保持。旧23项是 producer 接通前证据，当前联合结果单独记录。Rust主completed turn的显式ref编码随后通过父代storage65项，含9组终态引用及旧opaque边界夹具同步。实际主plain随后由原Session完成门消费本次result/final ref，assistant与turn同批保存引用，queue promotion保原独立下一批；旧物理output与真实压缩start上限夹具同步后，父代当前源码interactive19＋compaction13＋main10共42项全绿，独立main10＋terminal9复核通过，已验收此生产链。调查／child纠正随后均在原两消息批消费本次actual采用result/ref，反馈保持无引用；child最终同qualified state锁再核working／原turn／!closing。父代workflow相关48项、旧cache夹具同步后workflow17项、两链＋原delegation31项与独立新目标12项通过，组合链已接受。采用前停止、350000 UTF-8 bytes单artifact、下一冻结与default HTTP wire/E、cold零采样有定向证据；采用后窗口为原qualification与state锁裁决论证，未新增强达测试端口。
- [x] 直接 request 缓存：按[响应设计](design-f11-response.md#直接-request-缓存的引用与检查点归属)先落实 checkpoint 当前 inputRef 与 continuation 原 head 重绑定，再由 codec 用现有不可变批次快照验证同 key 精确继承条目，最后在原成功采用批消费实际 ref。Python 归属 metadata 已通过父代89项／117子例验收，TS 同项已通过父代 build＋218项，Rust pure／公开新测及6个相邻 target 合计75项通过，覆盖原成功批、旧 head／嵌套续行、loop 隔离、拒写和停止／关闭／撤销；两者均只绑定当前 checkpoint，不改变缓存正文或生产引用。Python codec 已通过父代7个响应／Journal套件58项／340子例，复用现有不可变 snapshot 校精确 head 同 key 完整条目；旧 opaque fixture 同步保无引用及深层业务表示，新已知坏 ref 零发布。TS codec 也经父代 build＋6文件458项通过，真实ref生产及旧归属／非正文cap夹具同步后，父代六目标123项全绿，整链独立136项、4个direct故障及2个混合引用探针通过，已接受；Python actual direct生产者与旧缓存预期同步后，父代69项／153子例通过；整链独立26项／121子例及2个反序混合引用／实际write-fsync探针通过，已接受其明确覆盖限制。Rust codec 父代storage56项通过，真实ref生产接通且旧归属/direct/采用夹具同步后，父代当前源码六target52项全通过，独立producer8＋归属9＋cachecodec10合计27项通过且已接受；cache-hit当前原模型read依序归F12，不从最新 singleton 或相等正文推断。
- [x] session／conversation 观察与真实预览：Python session/conversation已提交activity观察已实现，父代最终8套件127项／186子例、独立47项／59子例及两探针12子例通过，已接受此单项；无订阅者零捕获，注册先于初snapshot固定、逐原seq/runtime恢复与32项含inflight预算、双metadata当前read和close/aclose退出，真实拒写零通知。其余按[原生观察设计](design-f11-watch.md)推进；Python惰性工具metadata纯投影已由父代六目标85项／162子例通过；watch逐项接线和旧混合事件夹具同步后，父代六目标99项／164子例、独立46项／116子例及工具组中途溢出探针通过，已接受。activity与工具组共用原seq/runtime，每项独立双read，空组／末项立即释放整条通知额度，不读正文／附件。后续接input消息、TS/Rust input状态、Rust活动/工具观察及真实模型预览；Python原input状态已接受，父代43项／71子例、独立15项与same-ref预算反例修后对照通过。TS工具metadata纯cursor也已通过父代79项组合，原owner/配对/loop scope、11字段/零正文I/O与remaining即时释放就绪；Session逐项交付另项。TS session/conversation活动观察已接原五成功append边界，父代最终58项通过。独立review发现的query getter在登记与initial之间重入、普通异常双抛两项已分别修复，原reviewer25项及两个真实public探针修后对照均通过，已接受该单项；规范化后的seq是注册初始边界，不拒绝合法getter。原 request／attempt 绑定、撤权／close／退出清理，不写永久token事件账本。本轮续推：Rust session/conversation 活动观察由在途实现经四处测试侧修复与注册顺序（先登记后固定边界，边界捕获失败注销）纠正后父代亲验 12 项通过，独立复核发现注册顺序违约（阻断）与 usage.rs 文件表缺口（非阻断），前者已修并亲验、后者父代已补；Rust 工具 metadata 事件仍后续。TS input 状态观察新增 21 项（互斥/身份比较/终态/逐项授权/1MiB/单推进者等四 channel 真实入口），事实读取计费移出归一化使 slow-observer 不再被误归一为 corrupt-session（损坏路径保持），父代 build＋2061 项通过，限定独立复核四点（scope 时序、按 seq 准备+JSON 身份、终态/额度、计费修复）全部符合。Rust input 状态观察 8 项起步后经交叉复核修复至 11 项：interactive 非 result 事件补 `partial:null` 对齐 Python/TS（错误断言与注释同步改正）、计量口径收敛为物化临时正文＋唯一 raw/decoded artifact 副本（移除 published 基线与 pending identity，500KiB/530KiB 真实 artifact 边界两例替代 3 倍计数依赖）、retained_bytes&gt;0 路径以删文件反向断言证端到端执行、补 shared steer 与 discarded 用例、README 与 tests/README 同步；父代亲跑 11+12 项及 facts/value/find/list 相邻 40 项保持，lib 单测暴露的 helper 自相矛盾（initial 通知携非空 changed）由父代一行修正后 Rust 全量复跑确认。开放输入 historyHead 随 head 推进逐批真实变化故长 turn 多 snapshot，与 inputs 设计第 18 行一致。Python 主 turn 消息观察（11 项）与四 watch 文件 54 项/73 子例通过，父代抽核实现（物理序、共享 steer 各自 InputView、child 隔离、逐项材料重查、组内 aclose、预算计整组、重入 append 保组）后接受。剩余增量已全部交付：Rust 工具 metadata 事件(惰性游标/changed-ids 原序去重/argsDigest 三态/配对活性,17 项含 loop 轮过滤与组额度,父代亲验 lib402+17+11)、TS input 消息事件(物理序 message→同 seq 清 partial snapshot→result、changedIds 前缀闭包逐条重授权、child/他 turn/兄弟分支排除、共享 steer 各自 InputView,父代 build＋2070 项)、Rust input 消息事件(同合同镜像,首版前缀 DTO 缺陷被测试当场暴露后修正,17 项,父代亲验 lib403+17+17)。真实预览三语言全部落地并互相镜像:Python 参考实现(observe_delta 折入/settle 在 append 内通知前/authorize_preview 全链/32+1MiB 计 delta,1143 项全量,5 条设计-现状观察固化为跨语言契约——delta commitSeq=捕获时 journal head、attempt 按 requestRef 归并等);TS(2081 项,4 项旧纯投影断言按设计放宽同步);Rust(405+17+17+11,observation 锁不反向取 state 锁、append_observed_attempts 持 guard 不重复加锁,cancel 窗口一因 tokio LIFO 不可交错按等价合同覆盖)。三个跨语言交叉独立复核(Python 11 项/TS 41 项/Rust 45 项亲跑)均零阻断发现。已知跨语言差异记录:TS 公开历史投影不携 responseRef(各语言复用本语言公开投影的既有边界);主 conversationId 形态 TS='main' vs Py/Rust=生命周期 UUID(design-f11-response 已明文允许);close 与 scope 冲突报错顺序 TS/Rust 先 session-closed、Python 先 scope(设计未规定,维持现状)。本项收口。
- [x] 三语言集成、相关全量、源码外实际分发消费、独立 review、文档同步与 F11 独立提交；此后再进入 F12。

  - **三语言最终全量（父代静机亲跑）**：Python **1143 passed / 1616 subtests / 0 failed**；TypeScript **2081/2081**；Rust `--no-fail-fast` **1036 项/0 失败**（含 workflow_phase_gate 的 SERIAL 锁中毒修复改 `unwrap_or_else(into_inner)`，消除单败级联掩盖六项假失败的测试基建隐患）。
  - **parallel-tools 时序族根因收口**：TS `original deadline timer...` 用例的 150ms deadline 在全量并行负载下先于两个工具启动到达，`until` 前提永假——非 SDK 缺陷；deadline 提至 2000ms（工具被 gate 永久挂起，断言语义不变）＋等待预算 10s 后全量三次干净通过；Python 同族一次负载抖动隔离复跑全绿。
  - **源码外实际分发消费**：三语言 0.1.0 产物隔离构建（uv PEP 517 wheel／/tmp 副本 npm pack／cargo package），仅经公开包入口消费 watch 全面（session 活动 snapshot/activity/tool、requestId 快照/message/delta/清 partial snapshot/result），冷重开旧 session **0 次派发**、幂等重放 0、新输入对照派发 1；产物审计 wheel 120／tarball 130+214／crate 158 个文件与工作区逐字 SHA 零差异，证据与 `artifact-audit.json` 保留在 `/tmp/solaris-f11-consumers.hvsCD7/`；wheel `03b3155b…892e`、tarball `e1bd98df…59e2`、crate `a4c59270…b2d`。
  - **独立 review**：三个跨语言交叉复核（Python 预览 11 项／TS 消息+预览 41 项／Rust 工具+消息+预览 45 项亲跑）均**零阻断、零待修**；此前增量另有 Rust 活动 watch（注册顺序违约已修）、Rust input 状态（partial:null+计量口径）、TS input 状态四点等独立复核闭环。
  - **登记项裁决**：`estimate_input_tokens` 维持 `pub(crate)` 不导出（夹具侧 hydrate/wire_input 镜像真实投影已消除漂移类，不为测试便利扩公共 API）；close-vs-scope 报错顺序差异（TS/Rust 先 session-closed、Python 先 scope）设计未规定，维持现状并在此记录；工作区 `dist/` 陈旧残留为未跟踪构建产物，打包含新构建不受影响。
  - **里程碑状态**：F11 全部子项（usage、activity、facts/value、inputs、response/context、观察与真实预览）三语言交付并验收；本次会话 F11 独立提交保存。受控 protocol 与本地分发包验证不代表外部模型或 MCP 联调；未 registry 发布、包与共同 schema 版本保持首次正式发布前 0.1.0。Rust 专用构建输出与 /tmp 验证目录已清理，锁文件保留。

## S7 同阶段并行调查（2026-11-06，已验收）

S5 已独立提交 `68c71e6`。本阶段把宿主原生组合不同 key 的 investigate 正式纳入合同，不新增launch、调度器或调查并发配置；具体所有者与内部约定见[设计](design-s7-investigations.md)。首次正式发布前包/schema仍0.1.0。

- [x] 单 key 在途唯一与多 key 外部等待重叠：Context原invocation登记/释放，候选从最新checkpoint合并自身key，真实拒写零幽灵carrier。Python 8项+4subtests、TS7项、Rust8项及各自相邻回归通过，父代已核实际diff。
- [x] TypeScript调查完成原子批：原共享end先配对再settle的路径已将待提交facts交原调查完成者，与候选同批；9项新场景及共享主/child/end/steer定向通过（总68），父代已验收。
- [x] 全收尾阶段门：save/finish在调查在途时拒绝，最后宿主回调后重查；Rust与登记使用统一gate→SessionState锁序。Python 57项/35subtests及generation7项、TS93项（新37项）、Rust68项通过；save最终资格后从latest纯派生，TS成功收尾的调查失败条目合并保留回调内saved，真实拒写零采用。
- [x] invocation结束撤销：正常提前返回、异常、停止、close与期限先关闭原资格，再由原driver有限收尾；直接sample、调查、summary、工具及创建链child／孙级消费原不可替换资格，冷恢复不带旧token。Python188项／74子例、TS192项、Rust165项相邻回归通过；后续局部修正含入最终全量。
- [x] 多pending停止记账：按原input及requestRef/attempt身份结算全部在途项，不被更新的已完成兄弟遮蔽，不误标其他turn或loop轮。三语言真实双调查cancel/close、冷开、Journal拒写及相邻回归通过；Py80项+8subtests、TS27项、Rust3模块+2入口+35相邻，父代已验收。Py/TS沿既有权威混键规则保留身份。
- [x] 恢复额度：原submissionId+scoped key的answer attempts及其turn工具调用累计，root/loop/continuation不刷新；Python16项+10subtests、TS26项、Rust13项定向已过并验收。Rust原共享选择解析身份，错误沿Result传播，工具计原answer turns与current turn并集。
- [x] Rust原attempt身份复核修正：独立静态审查与父代核对发现停止选择漏掉legacy键，原预算prefix又漏计或串计相近request ref；停止／额度现共用select_attempts，suffixed始终优先、冲突terminal报corrupt-session，原key／计量保持。6项停止模块+30项相邻入口及13项额度回归通过，父代验收。
- [x] 独立审查及修复：Luna静态核三语言原资格、提交与child链，先前独立审查发现Rust旧attempt遗漏并由父代复核；TS safe撤销清理重复内联大参数已改为派发前固定原argumentsRef／preparedRef，72项定向通过，原审查者复核关闭。父代发现Python child在拒写前登记会留下ghost并掩盖原错误，改为append成功后登记／完整镜像／启动，40项／14子例通过，另一Luna限定复核无阻断。审查均未独立执行全量或外推全库。
- [x] 三语言最终全量：Python **648 passed／573 subtests**，TypeScript **647 passed**，Rust **583 passed（228单元+355集成）**。Python timeline合成attempt补冻结请求身份，close只允许原attempt结算及时间线head一批；TS两项故障Journal旧close成功预期改为传播storage-failed并检查资源释放；Rust timeline调查在途save旧成功预期改为409及完整零提交。原direct request对照与后续安全点保持。Rust过期summary仅最终资格失败时保原pending由Session结算，不覆盖关闭前已提交成功。根12项spec、三语言各1项native spec、change及diff检查通过，62个受影响代码文件均有模块README条目。
- [x] 实际0.1.0 wheel、tarball、crate在 `/tmp/solaris-s7-consumers.oliE1wXz/` 源码外仅经公开包入口消费：alpha／beta外部等待重叠、beta先交付，重复alpha与调查在途save／finish拒绝，最终按原调用顺序交付两个候选；每语言热执行2次模型、cold旧ID0次。101个Python运行源码／提示资产、172个TS编译JS／声明／提示资产、107个Rust源码文件与冻结候选逐字匹配，SHA-256见 `artifact-audit.json`；使用的最终产物在 `artifacts/{python-final,typescript-final,rust-final}/`，早期候选不作为完成证据。
- [x] 文档、共同合同与语言约束已同步，S7独立提交保存，不纳入演示文档或用户临时构建目录。受控protocol与真实Journal／本地分发验证不代表外部模型或MCP联调；未registry发布或版本递增。

最终wheel SHA-256 `233ef879d15e693078ac66aa2080f0a98d24adaab279edc8f588043ff4a2a99e`，tarball `c2d47e9aaefd44768c61daf98162ac0e08e69d2315f733957cac04f9023e7b37`，crate `1c36e507d58199a7936a9df9bf3b9bd926589544a5143e2f923740e7d11a22bc`。最终全量日志对应任务 `01a1af51-65d8-7783-aacf-685981ab778e`（Python）、`01a1af4c-61fd-7113-936f-a066de78f17e`（TS）、`01a1af4b-276b-79c0-bdb8-2f74e2d38fdf`（Rust）；源码外消费为 `01a1af52-5492-77e1-9d5c-56f4e9150479`。Rust专用target在验证后清理，工作区既有target、锁文件与全局缓存保留。

## S5 steer/inject（2026-11-06，已验收）

用户要求完成S5/S7并每阶段提交。S5落实已裁定的无目标turn steer：输入接纳、主step纳入、终态退化三个独立行为逐项实现，合同与所有者见[设计](design-s5-steer.md)。inject是内部纳入动作，不新增公开同义API。三语言需完成真实入口、停止/恢复与拒写、最终全量、实际分发消费和独立审查后提交。

- [x] 接纳增量：公共入口、原branch/幂等/读取权/容量/期限，忙时unbound next-step，空闲普通输入。Python9项（含真实clock重入turn完成的最终重定位红→绿）及相关26项/120子例；TS10项及相关42项；Rust7项及相关35项通过。父代亲核原单owner提交链，独立复跑Python9项与Rust7项，接受本增量；主step消费和终态回退尚待接线。
- [x] 主step消费：原序单批claim、普通答案/end完成门、原回执index与额度期限、N:1结果。三语言消费与接纳合跑最终 Python25项/2子例、TS22项、Rust16项通过；TS另22项队列/分支打断回归通过。父代实读最终提交门、配对索引、canonical停止身份与新增observe冷恢复链后接受本增量。续跑修正TS前会话6处半成品编译接线；Python共享并行工具期限改为owner原期限与边界期限取最早，真实child回归旧红（过期仍执行3项）→新绿（只执行首项）。尚未计为完整S5阶段通过。
- [x] 终态：失败/取消同批fallback、FIFO、cold/recover、不重复消息，忙时与当前分支。Python14项终态加相关75项/7子例、TS10项加相关55项及原observe恢复1项、Rust7项加相关38项/模块6项通过；各自真实cancel discard旧红→新绿，容量计存活steer、最后回调重入和真实Journal拒写已验证。父代实读原所有者与最终提交路径后接受。
- [x] 阶段集成、三语言全量、分发消费、独立审查与文档同步。父代最终 Python **595 passed / 516 subtests**、TypeScript **550 passed**、Rust **544 passed（223单元+321集成）**；根12项spec、三语言各1项native spec、change与diff空白检查通过。首次Python全量592过/1失败暴露无steer end拆批，原timeline断言不变，修复使end证据/回执/turn/合格point恢复同批；有效steer则把end extra与claim按序合批，新增expired-only及内部send延后两例，46项/4子例通过后再跑最终全量。
- [x] 实际0.1.0 wheel、tarball、crate在 `/tmp/solaris-s5-consumers.Px9t7Y/` 源码外仅经公开包入口验证：输入+steer共享原turn/结果；cancel discard丢弃普通followUp、未claim steer启动新turn；两场景热执行各2次模型，cold旧ID为0次。三产物运行源码逐字匹配冻结候选（Python96、TS83、Rust105文件），hash见该目录 `artifact-audit.json`。消费者首轮TS await/UUID和Rust when_idle返回值误用均在夹具修正，无SDK适配或断言放宽。GLM-5.3-Flash静态核Python终态/容量，GPT-6 Luna静态核TS/Rust完成竞争，父代对照关键源码与自有运行证据后接受，无范围内阻断；审查未独立跑测试、不外推全库审查。
- [x] S5以本阶段独立提交保存；S7按下一阶段实施，不混入本阶段提交。

本阶段只使用受控protocol与真实Journal及本地分发包，无外部模型/MCP联调、registry发布或版本递增。wheel SHA-256 `09f8ff67b08ff636aac5be0c3cf3df7e9b3672c5e450984babbde5ee1dd87846`，tarball `473680da5a73a2c03bcbcf531cf893aa567e63f63c10bcee7f2987d6b489a417`，crate `2271c0b849c90aac3912b493933ae09723031ce92978cc308e4253ce401551f3`。Rust构建在 `/tmp/solaris-s5-rust-target`，未清理既有工作区target或全局缓存。

## S6 有界普通工具批并行（2026-11-05，已验收）

用户明确要求先实施S6；S5/S7保持未实施。共同合同在tool-conversations定义显式有界并行，设计与模块责任见[工具批并行](design-s6-tools.md)。首次正式发布前包/schema仍0.1.0；本次没有发布、提交、迁移旧卷或改变工作区既有改动。

- [x] declarations：interactive/workflow/loop宿主limits.maxConcurrentTools正安全整数、缺省1、generation拒绝，session原快照固定，child沿channel读取，不开放运行时选择器。Python4项/11子例、TS3项、Rust配置3项及内部冷恢复单测通过；最终整树回归确认配置与runtime共同编译运行。
- [x] core/tool：连续普通声明按N固定分组，系统调用串行边界，外部等待重叠、回执原序；派发组原prepared+dispatchStarted同批，false占位区分未执行。真实入口覆盖N2/T5倒序完成、缺省1、interactive/workflow/loop/child、prepared/sources/deny/invalid/unknown、重入取消、真实Journal拒写零执行、cancel/close/原deadline/迟到、cold零派发与unsafe不重做。Python32项、TS25项、Rust21项专门并行回归均包含在最终全量中。
- [x] 独立审查闭环：已接纳observe后false尾项在三语言恢复时原序配齐再进下一模型；Rust审查复现snapshot被误认等待，Python同族真实前缀三项亦证红后修复；TS审查复现原有恢复/child工具额度归零，按原turn持久call身份派生计数修复，三反例红→绿。原审查者分别复核尾项3项、Rust admission3项/Python同族3项、TS额度3项，无剩余本轮阻断。审查范围限于S6与上述恢复组合，未声称覆盖全部历史功能。
- [x] 阶段门：父代最终Python **554 passed / 512 subtests**、TypeScript **518 passed**、Rust **521 passed（223单元+298集成）**；根12项spec、三语言各1项spec及rewrite-native-sdks change验证、diff空白检查通过。实际wheel/tarball/crate在源码外仅经公开包入口运行五工具N2 workflow，固定组与逆序完成仍产原序回执、peak2/模型2次，cold旧ID零模型/工具重派发。归档95个Python模块、83个TS构建模块、104个Rust源码文件与最终候选逐字核对。相关README、根架构和当前矩阵已同步。

最终分发证据保留在 `/tmp/solaris-s6-consumers.QuVckD/`：`evidence.json` SHA-256为 `433dbe5798871add334ad8b4f4d1a40578801b9d70740333f63c411ed8487166`，记录全量日志路径、各源文件及产物hash；最终目录为 `wheel-final2/`、`tarball-final/`、`crate-final/`，早期候选保留但不用于完成结论。wheel SHA-256 `5c0ccad692638b8686a84b2fa025e9132a698cb941b320fb1109aaf32ef4f3db`，tarball `f17620a828825f5e934de0350758a2c8c1110f99ea3548308200ebf9ddd3b773`，crate `dfd43da90083b31a32a29b8798c68a8b7a3953377054181696869468a6d224ec`。

验证使用受控protocol和真实持久层，未做外部模型/MCP联调或registry发布；Rust默认feature已验证，未额外宣称MCP feature验收。`scripts/check-release.py` 因仓库缺 `python/uv.lock` 无法完成，未为本项生成无关lock；三包manifest和根版本映射仍0.1.0，OpenSpec另行全通过。Rust原target与锁文件保留，S6构建输出位于 `/tmp/solaris-s6-rust-target`。

## S0.9 并行收益实测（2026-11-05，已验收）

S4 完成后按已约定顺序启动，实验协议见[并行收益实测](design-s09-performance.md)。本项只在隔离Python原型测W-parallel（不同key调查）和T-parallel（同批独立普通工具），保留真实授权、Journal/fsync和工具配对，不改公开API/合同或三语言运行实现。W先测现有异步investigate的宿主gather调用，不为测量预建launch；T只改变临时副本里的调度。

- [x] 确定可比工作量、Lm/Lt矩阵、单并发对照、放大延迟复核、冷开/取消/配对检查及两个实验计时互斥。
- [x] 分别交付逐次原始数据、来源hash和候选diff：W48次、T66次（均含单并发/放大延迟对照），114次cold重放均0新增model/fetch，T倒序完成控制保留模型序回执。父代已核原始样本、日志与配对，重算中位数；W首次遗漏18行已补，过强峰值断言和T首次汇总打印错误的原输出均留存，未隐去。
- [x] 完成两条在途停止控制和Qwen独立审查：W/T均cancelled、零end/成功finish、冷开零派发，父代核原始停止Journal；Qwen独立重算W/T数据、检查隔离diff/hash与稿件，无阻断。审查未独立复跑矩阵，其覆盖上限与脚本hash版本边界已披露。S5仍为下一项；数据支持优先评估已有异步investigate的多key等待合同，S6工具批并行保留为独立候选，本项不代替生产并行能力验收。

## S4 闭合 step 与压缩（2026-11-05，已验收）

设计与内部契约见[闭合派生及压缩接线](design-s4-closure.md)，共同语义见 tool-conversations「摘要只处理闭合的历史前缀」。三语言从原提交事实派生step，不增加持久StepRecord；interactive主轮、workflow调查与loop调查可在同一running turn内压缩较早的闭合轮次。

- [x] 记录解释：按固定快照物理首插序关联answer与assistant；summary/ask不覆盖归属，replaces共用请求族，pending只使本族开放，工具以原turn/callRef（Python/Rust同时核callId）配对，结果不越过首开放step。Python28、TS18、Rust12项解释测试，含稀疏index、非字典序与真实Journal冷重放。
- [x] 选区与来源：三语言context只消费闭合结束位置，物理index映射到可见位置后选最长预算内前缀，滚动保持原点。原始消息与旧请求不改写，采用投影只含一块；摘要正文用旧块+新增原文，引用仍取完整原范围。ask实际冻结私有historyUntilCommit，按原路径上界重建来源，后来摘要/兄弟seq不扩大旧闭包。
- [x] 执行接线：Python真实workflow/loop旧消费两例以context-budget证红；TS旧runtime三入口3/3红；Rust保留新预算gate而绕过压缩的两个running入口2/2红。三语言start三事实与adopt/replacement两事实分别同批提交；摘要最多两个真实编号attempt，不合格候选不修复。Rust另补原先缺少的共享严格P<W-O派发门。
- [x] 阶段集成与最终审查：三语言全量、实际分发消费、Opus/Qwen/DeepSeek独立审查均经父代核验接受；共享合同、语言spec、受影响模块README与根入口/矩阵已同步。根spec12/12、三个语言spec各1/1、最终diff空白检查通过。

父代最终全量：**Python 518 passed / 497 subtests；TypeScript 490 passed；Rust 496 passed（222单元+274集成）**。新增压缩执行目标Python16项/8子断言、TS20项、Rust13项均通过；Python ask3项/8子断言、TS真实ask两路径及相关25项、Rust History8项及相关26项分别验证固定版本/撤权/滚动/冷开。之前的16/20合跑计数不作为单文件项数。Rust公开LoopChannel仍无delegation配置，文件内SessionParts注入只证明内部线性loop来源；公开workflow分支使用真实AgentServer。

实际0.1.0 **wheel、npm tarball、crate**已在源码外独立环境仅从公开入口消费workflow与loop：每条路径3个工具各一次、5次模型派发（3工具轮→无工具摘要→end），冷重开旧ID均**0次派发**，原输入保留一次且近期工具原文仍在。wheel5份、tarball5份编译实现、crate10份S4/收尾源码与当前候选逐字一致；TS/Python修复后及Rust测试专用helper收尾后均已重新打包和消费。脚本及详细本机记录在 `/tmp/solaris-s4-consumers.S9DKmz/acceptance.md`。这属于受控协议与本地分发验证，不外推生产provider/IAM或断电；无commit、发布或版本递增，原Rust target保留。

### 审查发现及回归收口

- DeepSeek/Python复现close期间吞取消摘要仍采用并多派answer。修复在execution局部门：保存停止优先，closing经CancelledError保留检查点，原期限与currentexecute/read复查后才采用。原探针修后2/2不采用、总派发4次；冷开零派发，显式recover完成且原3个工具不重做。父代另发现summary两次派发均写:1覆盖费用，现独立:1/:2与终态/usage/finalFields冷重放均保留。五条旧红修绿；DeepSeek增量接受。
- Opus/TS首次静态review漏看采用前execute门，父代复读后要求增量核实。确认interactive在摘要等待期撤权后会采用且派发，workflow先采用后拒绝派发；四真实用例4/4旧红。现read→停止/期限→execute→停止/期限→append，追加回调重入取消的允许/拒绝双例，20/20目标及全量通过；Opus最终增量接受。旧pending推断已撤回，不登记为S4缺陷。
- TS全量9项旧夹具失败已纠正：facts授权按具体ctx调用窗口观察，调查后再撤权；大参数fixture只在本文件选足够48KB输入的窗口，保留原一次工具/两轮模型/唯一全文副本/MiB及零执行断言，无生产预算放宽。
- Rust期限500ms夹具在前三轮工具+fsync就已耗尽（诊断516ms、仅3次协议调用），不是越期派发。改用现Clock在+30s准备摘要、+60s原期限放候选，候选成功费用保留但零采用/后续answer；13/13与父代全量通过。Qwen独立运行13项并静态核预算、固定来源和原子提交，无可达阻断；ask仅静态覆盖，实际验收由父代完成。

包与共同schema仍为首次正式发布前0.1.0。**本次未交付**中断摘要阶段的恢复续做、endpoint超限后的自动压缩、headroom/keepRecent配置、manual/提前压缩及child自身触发；这些是独立缺口，不以S4闭合step完成替代。D-b循环合并仍须按实际复用与差异端口证据另评，不与本项捆绑。

## D-a 第一增量：Python 取消事务职责拆分（2026-11-05，已验收）

原 session 中断后从迁移前 dirty 快照继续验收，未把此前已接受的身份修复算入重构范围。实现与边界见[职责拆分设计](design-session-boundaries.md)：11 个原方法（含 cancel/interrupt_and_send 两入口及9个私有助手）连同 cancel_choices/词表移入 `session/stop.py`，公开入口保留原签名并薄委托；Session 继续唯一持有状态、Journal、驱动任务、恢复与关闭，有界 `_settle_stop` 及固定宽限的测试注入位置不变。`session.py` **1135→812行**，`stop.py` **362行**，没有第二状态所有者、兼容包装或新增防护。

- [x] 机械迁移复核：父代重跑规范化 AST 对照，11个迁出方法体等价，其余53个 Session 方法、公开签名、选择函数与常量未变。只规范化接收者、等价调用记法及文档字符串；停止提交、句柄登记、镜像、有界收尾与最后 pump 的顺序保持。
- [x] 阶段回归：迁移前既有定向 **52 passed / 128 subtests**；父代迁移后 Python 全量 **480 passed / 487 subtests**，未修改既有取消/打断断言。无语义调整，不新增镜像实现的测试。
- [x] 实际 wheel 消费：临时源码副本按 pyproject 声明的隔离后端构建0.1.0 wheel，独立venv在源码目录外仅经公开入口验证精确turn取消+preserve推进、满队列discard组合打断、旧ID当前cancel/read、when_idle及冷重开幂等/历史。热执行4次、冷重开及recover **0次派发**；wheel内session/stop源码与候选逐字一致。证据位于 `/tmp/solaris-session-recovery-01a1a419/stop-consumer-final.log` 与相邻consumer脚本，实际wheel在系统临时目录 `solaris-stop-wheel-0lpown32/dist/`。首次非隔离构建因本地未装setuptools失败，按声明的隔离构建通过；消费者首次误await同步recover，修正调用后通过，未改SDK。
- [x] 三模型独立审查：Opus核对结构/依赖，DeepSeek核对当前授权/分支/原子事务，Qwen核对生命周期/恢复边界，父代实读关键源码与证据后均接受，无阻塞。DeepSeek报告“仅旧ID捕获branch”笔误已纠正为仅新ID，并补用正确handoffs资源复核；Qwen的行级grep漏掉tuple import已纠正，以实际AST/运行时导入为据。三路未跑全量或wheel，不把父代证据称为reviewer独立运行。
- [x] 文档同步：session模块README、Python native-runtime spec、根验收矩阵和本台账已同步。公共API、共同schema、内部JSONL和包版本保持；本机受控验证不外推为生产provider/IAM或断电证据。

本增量的职责检查结论：事务顺序归stop，业务组批归interactive/workflow，身份与分支规则仍归原模块，驱动和状态仍归Session。局部变量名与import同名但无解析歧义，不作为重构追加项。

### S4 起点调查（历史，已进入本页顶部实施）

当时Python已有 `core/execution/round.py` 的共享真实调用链：interactive、调查及loop中的调查均经 `compact_before_dispatch`，但只传入终态turn集合，running turn内即使已有完整工具配对step也没有合法选区。该事实用于确定本轮消费者目标；精确接口已在[接线设计](design-s4-closure.md)定稿，当前代码、三语言验收及剩余独立能力以本页顶部为准。D-b循环合并仍按原触发条件评估，不预建通用循环或持久StepRecord。

## S3 后缺口收敛（2026-11-04，已验收）

用户要求逐项推进剩余实现，必要的行为取舍须带完整背景提问；每阶段重新加载 software-engineering，共同合同能确定的实现选择由本轮负责者落实。仅修实际可达路径，不增加假想攻击面、兼容层或第二状态所有者。基线为五笔 S3 提交后的 `c6bd7ca`。

- [x] Python 输入身份查找：submit、组合打断、continuation 共用只接受字符串的幂等查找，非字符串留给原 `_validate` 返回 invalid-request-id。没有前移正文/branch/完整格式校验，cancel→read 顺序保持。新增4项真实入口、116子场景在旧实现有22个 list/dict TypeError 失败，修复后通过；coder相关33项/123子断言通过，父代独立合跑接纳/打断/续行 **18 passed / 123 subtests**。本特性已通过父代及DeepSeek独立审查。
- [x] 三语言接纳与存储身份长度：Journal 只移除内部键的128字符总长截断，公开入口范围与 ASCII 字符规则、整行1MiB上限、原子提交/快照/重放不变，无业务前缀特判。Python四kind旧红8子场景，父代合跑19项/189子断言；TS真实128 submit旧红，父代build+相关17/17；Rust真实128 submit旧红，父代11项公开回归+12项Journal通过。原Py/Rust continuation以合法128失败的旧夹具，已换为实际超1MiB合批拒写，继续验证零发布、零死句柄及较小真实前缀正常续行。三语言本特性已通过父代与DeepSeek/Qwen/Opus独立审查。
- [x] TypeScript 队列容量：声明沿现有正安全整数与 allowed-key 机制接入 maxQueuedInputs，唯一判据在 InteractiveSession 从原 queue 与最终待提交 input 修订派生临时集合，覆盖普通接纳、preserve、discard、队首晋升与过期释放。零新计数器、锁、预留或持久容量。6项新测试原实现0/6，只通声明2/6，最终coder41/41；父代独立build+28/28，含满队列当前权限/幂等、单批停止、clock重入与真实冷恢复。本实现已通过父代及Opus独立审查。
- [x] operationId 共同身份：DeepSeek/Qwen独立审查确认Py/TS最长120而Rust仅判非空。用户在完整背景问题中选择**统一1–128字符，与requestId同ASCII格式，非法统一invalid-request-id/400**。根timeline合同已补格式与冷重试场景，三语言均已落实；原“给Journal前缀让位”的注释移除。Python仅调整原fullmatch范围；TS仅调整量词与注释；Rust在原非空校验的位置以私有ASCII判据替换，不借含正文的validator。父代Python相关47项/165子断言、三语言全量及实际包链均通过；三模型补看此增量后无阻塞。包与schema仍为首次正式发布前0.1.0，无迁移/兼容路径。
- [x] 本批真实入口集成、必要独立审查与文档收尾：Python **480 passed / 487 subtests**、TypeScript **426 passed**、Rust **445 passed**；根spec **12/12**、三语言spec各 **1/1** 与diff空白检查通过。实际wheel/tarball/.crate在源码外只从公开入口跑通128字符A输入→真实save/finish→128字符rewind→空B→128字符B续行→冷重试，129的submit/continue/rewind均400且公开快照不变，initial=1、advance=3、provider/credential=0。父代已实读消费者、依赖/加载位置、实际成功日志与产物审计；证据保留于 `/tmp/solaris-s3-artifacts.KP2HhC/acceptance.md`（临时本机证据）。三模型原范围及operationId增量审查均接受，本阶段完成。实际crate含既有跟踪的check2探测二进制/源码、TS包含源码/测试，已登记到开发文档为正式发布前独立包范围清理项，本批未删除或改包策略。（该清理项已于 2026-11-10 收口：check2 两文件移除，Cargo.toml 显式 include 白名单并以 `cargo package --list` 验证打包清单。）

### 本批独立审查与裁决

- DeepSeek/Python 实读接纳、continuation、停止、分支和Journal调用链，独立运行新身份4项/116子断言、长度5项/73子断言、相关既有51项/42子断言及29项，并在一次性旧源码副本重现不可哈希ID与前缀截断失败。范围内通过。非字符串仍可能先命中原分支/名额错误，这是保留错误优先级，不把格式校验前移。branches 中过时的Journal128论证与operationId120上限由独立身份修复同步处理。
- Qwen/Rust 实读实际diff/入口/快照与真实拒写，独立Journal12项、长度4项、continuation6项通过。范围内通过。900KB checkpoint注释经复算成立（state正文400KB+saved500KB），撤回最初措辞疑问；既有append/重放形状检查差异不在本批扩防御。
- Opus/TypeScript 实读Session、InteractiveSession、inbox、配置和Journal，独立build+新两文件12/12。范围内通过。初次误用了不存在的skill名，随后成功加载准确的software-engineering入口及handoffs/typescript并复核，结论不变。候选集合内的类型断言依赖本模块实际组装事实，无需重复运行时校验；busy时尚未处置的过期queued仍占容量，符合既有queued计数与晋升时处理规则，无新后台timer。

operationId增量审查：DeepSeek/Python独立3项/33子断言与fullmatch边界探测，Opus/TS实读最终command/caller，Qwen/Rust独立3项及字符判据等价检查，均无阻塞。Python非法ID循环未单独钉住“授权零问询”是非阻塞建议：本次没有移动原检查顺序，父代实读即能证明，现有行为验证足够当前范围；下次真实调整身份/授权顺序时须补对应反例。父代对TS `$` 尾换行的初步疑问被双方真实Node26探针否证，已撤回无必要额外assertion，最终保留原成熟匹配。根共同格式及三语言入口规则清晰，无新公共ID抽象。

三份审查均由父代对照关键源码及自身定向/阶段证据接受；整体集成与实际分发消费已通过。本机受控协议/恢复测试不外推为生产provider/IAM或断电证据。

每个实现和阶段验收均复核职责/依赖方向、状态所有者、边界两侧输入输出/错误/提交约束，以及重复逻辑、死代码、无依据抽象和过度防御。已发现的局部根因当项修复；跨职责的结构债务单独安排，不用新增校验掩盖边界问题。本批身份修复的复核结论：入口持有业务身份格式/幂等/当前权限，Journal 持有编码/整批持久化，二者不再共享不适用的长度上限；未增加第二状态、前缀特例或兼容路径。

结构债务按职责独立推进：D-a 第一增量的 Python 取消与组合打断事务已完成行为保持拆分，验收见本页顶部；具体落点与不变量见[职责拆分设计](design-session-boundaries.md)。Session 保留原状态与驱动生命周期，现有 interactive/workflow 原组批者继续持有各自业务记录。D4 记录形状归属随具体消费者收口。D-b 循环合并仍需 S4 的实际复用与差异端口证据，不能为目录整齐预建通用循环。

## S3 实施（2026-11-04，用户授权提交检查点后继续）

检查点：`6e0387c`。当前设计见 [S3 接线裁决](design-s3-integration.md)，替代 F9-3 旧 origins 候选与旧冻结条目；本次用户指令已解除实施冻结。按模块负责的独立行为串行集成，同项三语言同步验收。**S3 实现、真实入口集成、源码外分发消费与三模型独立 review 均已完成；本节是当前验收记录，下方历史任务保留当时状态。**

- [x] 物理固定版本快照：Journal 按 seq 集合和 until 上界重建每 id 的范围内最后版本；冷重放/尾修/写拒绝/值所有权验证。Python 4 项新测试父代复验通过，TS 4 项加恢复 5 项在补齐正常 build 的 prompts 资源后 9/9，Rust storage 定向 11/11；接口已供 session 消费，阶段集成与独立 review 证据见下。
- [x] 业务提交接线：三语言 interactive/workflow 每个业务批同批 node/head，根与完整收尾/save 边界发 point；rewind 控制批不造业务节点，保留原组批。Python 新5项及253项相关定向通过；Rust 新5项、153项其余集成与27项单元通过，all-targets check通过；TS 新5项+既有42项定向及类型检查通过，父代补齐本语言规格/测试文档且校验1/1。其后已完成阶段集成与独立 review，证据见下。
- [x] 分支历史与模型上下文：全局物理下标只增，分支按祖先集合过滤；消息页使用绑定 session/branch/head/until 的不透明 nextCursor，三语言公开形状统一。
  - TS 主链及原协调回执闭包已验收：原122项定向、修复后45项通过；Python 最终闭包72项/14子断言通过，裸参数校验顺序修正后6项通过并验收；Rust observe 原计数前缀只导入已配对回执，修正后 History6项、delegation11项、workflow_delegation7项通过。safePoints：Python39项/67子断言、Rust3项新测加17项既有测试、TS9项运行均已验收。TS 材料执行接线最终12项由父代独立运行通过，补充工具与恢复24项通过，含首次 unsafe flush 时同批声明缺失记录的实际修复；History 配对校验保持严格。上述为定向证据，阶段总验收见下。
- [x] 分支输入与 workflow 续行：新输入提交边界检查 current，旧 ID 先幂等；新 submission 继承选中 checkpoint 不重 initial，独立 scope/期限/预算，恢复不驱动祖先。
  - Python 普通接纳61项/2子断言、显式续行6项新测及相关回归最终63项/2子断言已验收，含真实 Journal 拒绝、授权重入竞争及两类额度冷恢复；未给现不接受 timeout 配置的 WorkflowChannel 增加期限配置。后续父代实际复现 initial 同步重入使根分支接纳两个输入，已在普通接纳 owner 的最终 append 前补捕获 branch、同 ID 与单输入名额复核；2项新增回归及相关27项/7子断言通过。父代随后在 continuation 的真实 read 回调同步接纳同一 B requestId，内层已完成而外层错误返回 input-limit；已在续行 staging 后、最终名额复核前重查同 ID 并按当前 read 返回原句柄，旧红修绿，14项/4子断言通过。Rust 普通接纳3项与旧 ID 锁外读取授权1项及相关回归已验收；共享 delivery staging/claim 及冷开 inbox 收养通过原41项及新增冷消费回归，显式续行6项、History6项与材料闭包1项由父代独立合跑13项通过；原 facts API 的三项回归已将自身精确授权窗口与新增 History/旧 ID read 分开，3项及续行6项通过。TS 普通分支接纳3项及相关71项已验收，共享投递与冷消费合跑31项通过；父代实际复现 ordinary workflow initial 重入接纳同一 requestId 后外层返回 input-limit，普通接纳已在 staging 后、最终 branch/名额复核前重查同 ID 并按当前 read 返回原句柄，新增1项原红修绿，原接纳两项及续行6项通过。显式续行6项及相关66项通过，去重复恢复绑定后受影响冷恢复8项复验通过，接纳额外 execute 门已按三语言一致性审查移除。
- [x] 事实读取与当前授权：继承前缀可读、兄弟分支不可读，每页/每次交付复核原来源；不新增尚未接线的通用 surface 或 HTTP。已采用调查候选的缓存返回也须复核原 conversation 的当前来源权限；Rust 已接入，Python 已修复父代真实复现的交付撤权缺口，新1项/2子断言与相关33项/2子断言通过，TS 也已在续行交付路径接入并通过材料当前授权回归。接纳续行时的允许不能代替随后 advance 内缓存命中交付时的当前读取检查。
  - 执行前的证据读取资格单独接线：Rust 已用所选 snapshot 实际 callRefs 认领原产出，按原读取操作及 producer prepared 两项 read 授权，新3项/History6项/tools16项/f5材料2项通过；Python 新3项与相关回归合跑50项/7子断言已验收，TS 三项新测及 History/原归属共12项父代独立复验通过，unsafe 多调用声明补齐后工具/恢复24项通过。B 猜 A4 ref 必须零证据读取，不得以事后拒交付冒充隔离。History 沿实际来源闭包复核原产出；Rust 完整历史、ask 冻结前缀及 observe 已消费回执本来带上先前 producer，新增1项真实静态撤权/Unknown 回归及 History6项通过，未添加重复授权层。固定 History 另暴露旧扫尾回执缺物理 index，已在原 owner 最小修正，F5整组19项通过。
- [x] 控制与当前分支视图：取消及组合打断捕获目标 branch，授权后在最终提交段复查，精确旧 turn 的原回执可按归属重试；rewind 复核目标点的来源读取权；session view 从 current 和本分支输入派生 branch/active/status，空新分支为 open 且不展示祖先结果。Python 分支取消3项及相关33项/2子断言、组合打断3项及相关29项/5子断言已验收；Rust 分支取消3项及相关24项、组合打断3项及相关21项已验收，TS 分支取消3项及相关36项已验收，组合打断3项及相关25项通过。三语言 rewind 目标授权均已接线：Rust 新3项、History6项与续行6项由父代独立合跑15项；Python 同组15项通过；TS 加 timeline 命令共21项通过，父代 review 发现的调用参数别名变异缺口已在回调前捕获本地 command 修复，原3项内两时点反例回归及21项复验通过。当前分支视图：Python 新2项及相关42项通过，删除新产生的旧全分支状态死路径后相关16项通过；Rust 新2项加取消/续行由父代合跑11项通过，TS 新2项及类型检查通过，包含真实空 fork、冷读取/恢复不派发、续行业务 active 及新 fork 的 blocked active；旧全局 interactive.status 死路径已删除。原 interactive 整体 view 比较同步补 branch/active。父代真实 TS 重现的 safe 工具收尾期间切换缺口已修复：openWork 计入既有 Submission.settling，新1项原红修绿及相关16项通过；安全点查询仍列旧点，没有新增持久运行标志。
- [x] 里程碑与异构 review：真实 A4 排除/冻结 A 读取/旧快照/幂等/continuation 冷恢复；Opus/Qwen/DeepSeek 独立检查并由父代逐项复核接受。
  - 测试夹具适配已完成：TS initial 同步重入改为真实不同 ID 单输入名额竞争，保留 settling 忙态，相关11项通过；S2 两处 crash prefix 补完整合法 timeline/root/原输入 branch，原业务断言不变，相关18项无排除通过；delegation facts 三项以精确 API 窗口计数，相关12项通过。Rust 首个 rewind 改用真实 A1/A2/A3 安全点并保全初始化共享前缀、冻结 A 与冷重开；忙时查询精确列已提交点、活输入仍拒 rewind，两个 target 11项通过；旧 ID 的回调 view 改核对真实空 B，blocked 合成输入补实际 current branch 归属，17项安全点测试通过。Python timeline_commands 的14项旧夹具根链排除初始化 conversation/checkpoint，现已沿真实根继续、workflow 使用真实 submit/save/finish，46项/67子断言通过。
  - 父代 review 的 TS rewind 实际反例已修复：目标 read 回调修改 caller-owned request.pointId 后，旧实现授权 A3 却提交 A4（只询问 prefix 来源）。现在在宿主回调前固定本次 operationId/pointId/expectedHead，全流程绑定同一目标；操作授权及资源 read 两时点回归均通过，21项复验通过。
  - 阶段集成当前证据：父代 Python 全量 **469 passed / 273 subtests**；Rust 六处旧断言/夹具修正后，父代 `cargo test --no-fail-fast` **437 passed**。Python wheel 与 Rust 实际 `.crate` 在源码外通过公开 continuation、空分支 view、旧 ID 与冷重开消费。TS 第一次全量的唯一失败来自旧 prepared 授权夹具同时拒 execute/read；将策略准确限定为 execute 拒绝后，原零派发/快照断言保留，相关11项和父代 `npm test` **411/411** 通过。tarball 的源码外公开消费也已通过。根 spec **12/12** 与三个语言 spec 各 **1/1** 通过；Python view 与 TS History 缺失的 Scenario 块已按真实用例补齐。Opus/TS 与共享边界、Qwen/Rust、DeepSeek/Python 的独立审查均已由父代核验接受，S3 阶段完成。受控测试与本机分发消费不扩展为生产 provider/IAM 联调或断电证据。

### S3 独立 review 与裁决（已闭环）

- DeepSeek/Python：指定 S3 模块独立运行 **32 passed / 16 subtests**，范围内接受。发现不可哈希的 request_id（list/dict）在幂等 dict.get 前触发原生 TypeError；父代对照 `6e0387c` 确认 submit/interrupt 在 S2 已有同序。该新输入类型校验缺口独立登记，后续统一覆盖普通接纳、控制与 continuation，不在 S3 增加零散校验分支；有效字符串旧 ID 的当前 read 优先规则保持。
- Qwen/Rust：最终结论为范围内接受，无阻塞；未独立运行测试的限制明确保留。首轮候选由父代逐项核对并由 reviewer 实读撤回：admission 实际使用 workflow-start，调查冻结请求实际经 attribution 写 submissionId/conversationKey，均有现有真实用例覆盖；不按误读另改生产。capabilities.rewind 条款位于 HTTP GET session 适配表，本轮 SDK view 合同只扩 branch/active，generation/loop 形状保持。实际确认的重复是消息与安全点的 hex/JSON 游标字节编解码，现已收敛到 History owner，保持两类绑定及 token 形状；定向26项、父代最终 Rust 全量437项与重新打包的源码外 crate 消费均通过。原 preparedRef 物化分处不同读取边界且未发现形状或授权漂移，不为假想变化增加通用材料层。
- Opus/TypeScript 与共享边界：前三次尝试因 529/502 服务错误未交付，均已取消并释放，不计作审查通过。本次独立任务完整实读固定 History/物理快照与 rewind、workflow 续行/缓存/额度、分支取消/组合打断、artifact 执行前归属与两段 read、当前分支视图五组接口，范围内接受，无阻塞发现。父代复读关键提交与授权边界后接受；review 未运行测试、未独立展开 records/inbox/evidence 依赖的限制保留，这些依赖已有逐项验收及父代阶段全量/真实入口证据。
- 文档收尾：Rust 已使用 snapshot 入口的陈旧 dead_code 属性已移除并通过 all-targets 检查；TS 规格首页、surface 的冻结请求归属说明及 session README 的 artifact 接线旧句已按实际源码修正。87个变动源码文件涉及31个目录，模块 README 存在性检查通过。

本轮验证另发现 TS 既有输入 ID 上界不一致：入口允许 128 字符，但 Journal 将 `input:` 前缀计入 128 字符总长，实际 123–128 字符会以 `invalid-change` 拒写。续行用可落盘的 122 字符验证独立 UUID scope；该共同接纳/存储边界问题单独登记，未降低公开入口声明，也未在 S3 增加兼容路径。

## S2 登记项收敛批（2026-11-04，用户授权先收敛一批再进入 S3）

本节记录当前状态；下方 S0/S1/S2 条目保留当时的验收证据，不能用历史全绿代替本批验收。

- [x] 队首到期：Python/Rust 在晋升入口直接 discarded/deadline，不建 turn/消息、不派发；完成等待方并继续 FIFO。两侧各 3 项过期前缀/全过期/blocked 不越位回归通过，原接纳时间与期限保持。依据 runtime/05 §5.1.1，同步根 interactive-channel 合同；TS 已有对应行为。
- [x] TS E3 调查与真实写失败回归：合法镜像链没有可恢复失败点、同步宿主回调或 await，Promise continuation 不同步反抛。**无需改生产排序**；新增真实 `record-too-large` 拒绝测试，验证零新事实/零死句柄、旧 turn 仍可完成。此前把 Python 注入结果推广为三语言缺陷的判断过强；Python 已做排序变更保留，未来镜像链引入真实可失败操作时重评。
- [x] S2 验收缺口：三语言各新增一项 turnId+preserve+逆字典序双输入 FIFO 回归，及一项真实 Journal 超限拒绝零事实/零死句柄回归。Python 重复 `_attempt_history` 删除前一份。覆盖补齐不虚构旧实现应红。
- [x] loop 取消设计收口：`magpie/gpt-6.1-sol` 与 `qwen/deepseek-v4.1-flash` 独立调查。会话级停止回执与轮次结果分开，停止未来触发归 schedule；不为从未 submit 的 session 伪造 input/first/anchorAt。等待间隔取消本已支持，旧登记“空闲均拒绝”更正为“未首次提交时拒绝”。`scope=current-turn` 保留未来调度，根 spec 与 service/03 的旧表述已同步。已启动回执、未启动停止、缺执行实现的控制面载入分别为后续独立实施项；本批不宣称已实现。
- [x] Rust loop 停止/定时接纳事务竞争：`admit` 在最终锁内复查 closing/调度/固定点，组批、追加、镜像与任务登记不解锁；取消在该锁内选择当前轮并提交停止；block/recover/close 使用同一边界，旧回调不能覆盖停止或漏过当前轮。3 项真实 API、多线程、有界屏障回归通过；未新增状态或改变回执。
- [x] steer/send 合同边界澄清：外部 steer 不绑定目标 turn；内部 send 已绑定 turn。两者终态后处置不同，原条款不构成相互矛盾；根 conversation-delegation 已补适用范围，本批不加运行时能力。
- [x] 阶段异构 review：`neorouter/claude-opus-4-8` 检查 Rust 锁边界，`qwen/qwen3.8-flash` 检查共同合同增量，`opencode/deepseek-v4.1-flash` 检查 Python/TS 实现与回归。父代逐项复核后接受；无阻塞代码发现。Python 总览遗漏期限限定已补；“消息页与 safe-points 形状冲突”经条款适用范围反证撤回，既有 L-2 分页差异仍独立登记。

**本批验收证据**：父代运行 Python 全量 **425 passed / 257 subtests**；Node v26 下 TypeScript `npm test` **366 passed**；Rust coder 最终 `cargo check --all-targets && cargo test` **392 passed**（含 FIFO，不含随后新增的写拒绝测试），父代随后将 4 个本批 target 一起运行 **8/8 passed**，含新增写拒绝项。Rust 当前合计 393 项可用，不声称父代重跑全量。根 `openspec validate --specs` **12/12**。期限恢复回归以真实接纳日志前缀/关闭重开建模，本批未新增 SIGKILL；竞态用例不声称穷尽 Mutex 调度。

**保留独立项**：TS 容量与消息分页 L-2、loop 专用回执/未首次提交停止/缺执行实现控制面载入、D-a session 拆分；Rust 冷重放 active 镜像与新 submit 的开放 turn 判定观察待独立确认，不扩本批。统一投递职责的根层说明/链接随 S3 衔接，steer 运行时仍待 S5。下方历史“仍未闭合”表反映上一轮状态，当前以本节为准。

本轮边界：不新增配置/输入校验特性、不为假想失败增加恢复层、不把私有日志字段差异当作公共 API 分歧；session 文件拆分 D-a 与 TS 容量分别保留独立任务。模型池及逐轮自检要求见 dispatch-discipline.md。

## S0 契约对齐与欠账修复批(2026-11-04 用户批准立项;依据 design-async-boundaries.md 两轮三方裁决)

裁决背景:用户提供 docs/research/deepseek-harness/{turns,async_react}.md 两份调研,经三轮异构模型独立判断(deepseek-flash/claude-opus-4-8/qwen3.8-max)+用户裁决收敛;记录见 design-async-boundaries.md。术语纪律:turn/step 标准词。**用户已裁**:steer 无绑定(turn 已终结→退化 next-turn);step=派生判定不建持久记录;TS 提交粒度按 replay 分档;新并行一律实测门控;session 拆分触发器制。

- [x] S0-E2 TS 混合批崩溃→corrupt-session 修复 ✅(2026-11-04 交付并 review 接受:真 SIGKILL 复现红→绿(corrupt-session 503 与诊断形态一致);方向 a=提前 flush 同批写入全体声明调用的 running 派发标记+两处配套(admittedWait 只认真接纳挂起、closeInterruptedBatch 收束等待挂起期间的兄弟调用);§5.5 三态诚实映射(failed+result-unknown,保守过度已披露);批级原子对照项保持;330/330(基线327+3)+主代隔离复验 3/3;变异自检双转红;文档4文件超限已说明(跨两模块+新增fixture,合理))
- [x] S0-E3-TS 冻结请求补 purpose/owner ✅(2026-11-04 交付并 review 接受:**PV 两轴重定向已就地应用**——origin(执行类)+purpose(answer/ask)+owner;6/6 构造点(interactive 轮/调查轮/直接 request/child/ask/generation)与 6 持久化点一一对应无遗漏;usageView 增 byOrigin/byPurpose 两维(Python 现单维,随 PV-Python 对齐);335/335 主代独立复验(330 实测基线+E2 的 3+E3 的 5);变异 5/5+1 等价变异识别正确;断言变更 1 处=钉住被消除的缺口,正当;summary 值域未落地如实报告=TS 无采样点,F10-2 缺口非本项遗漏)
- [x] S0-E3-Rust 同上 Rust 侧 ✅(2026-11-04 交付并 review 接受:**PV 两轴重定向就地应用**;attribution 单点实现+Carrier 枚举使采样位置成类型事实(直接采样不能凭空合成 conversationKey);355/0=基线351+4;定向 3/3 主代独立复验;/tmp 副本变异 5/5;未决如实上报=根 spec 旧名待 PV 合同批、Python ask 违约待 PV-Python、读侧属 F11-1)
- [x] S0-E5a Rust "最新 pending attempt"选取序 ✅(2026-11-04 交付并 review 接受:journal `order` 首插序索引(重放序=文件序,upsert 覆盖不改位,O(1) 增量,消费方零迭代序依赖已核查)+stop.rs latest_pending_attempt;与 Python/TS 逐位同语义;4 表驱动含字典序反例+冷重放等价;359/0 主代独立复验=355(E3 后)+4;**事故闭环**:误写 stop.rs→冻结→A13-R1 转录逐字恢复→resume 在恢复件上完成,处置链完整)
- [x] S0-E5b Rust open_work_of 补活输入守卫 ✅(2026-11-04 交付并 review 接受:LIVE_INPUTS(accepted/queued/blocked)+live_dispatch 全局判定,与 Python _live_dispatch/_LIVE_INPUTS 逐行对应、TS 同口径;孤儿反例在 safe_points 查询面与 rewind 命令面双测且均冷重开后断言;362/0 主代独立复验=359+3;守卫摘除双向验证;遗留如实登记=tests/README 陈计数待小任务、native-runtime spec:244 忙时词表待措辞补齐)
- [x] S0-TS-DC TS 五份派发副本收敛单 helper ✅(2026-11-04 交付并 review 接受:core/execution/dispatch.ts dispatchAttempt+四显式策略开关(recordsUnsent/keepsCause/deadlineFirst/settlesUnknown);真实差异表全保留;request.ts 不并入(重抛控制流+同批提交模型不兼容,与 Python 形态一致);三次绿测快照 335/335 零断言改动;合并终态 339/339;**发现既有缺口**:generation keepsCause=false 丢观测(TS 为缺口方,Python 传 error)——登记待裁;budget 外观察=根 README F5 授权先 parse 描述失实,单列)
- [x] S0-D1 TS 按 replay 分档补 running ✅(2026-11-04 交付并 review 接受:unsafe(缺省)派发前逐调用 markDispatch(带 prepared)+alreadyRunning 守卫保 E2 混合批形态;safe 保持批级原子;无委派会话重开收束缺口被发现并补接线(stageRunningClosures);活动停止不收束 plain 调用按 §5.5;7 处断言同步均溯源自被废除的批原子固化;339/339 主代独立复验;并行段批升级留 S6)
- [x] S0-D2/D3 turn 键与消息归属字段统一 + S0-PV purpose 词表修订(**合同文本已定稿 2026-11-04**:PV=usage-statistics:26-28 改两轴 Requirement(origin+purpose/answer|summary|ask+owner,:92 原文在新轴下自然成立);D2 经核 **05-conversations §5.1.1 已定义目标语义**(同批建 turn/延迟创建/queued 未绑定 turnId),属代码对齐违约非合同变更——键形为语言内部编码按 AGENTS 允许各异,语义统一即可;steer 无绑定+取消退化例外已写入 05-conversations(操作表+队列段)/interactive-channel(停止条款)/session-service(取消参数段)。**代码对齐待派**:D2-TS(键+词表+消息 turnId)、D2-Py/Rust(去预建 turn/终态单所有者)、D3 随 D2)
  - 注意:PV-Python 代码对齐 ✅(2026-11-04 交付并 review 接受:两轴终稿落地+ask/summary 两违约修复(变异双红)+usage 三维分组(byModel/byOrigin/byPurpose 对齐 TS)+snapshot.origin→owner 改名(消同名异物);396/257 主代独立复验=393+3;断言同步逐处理由;遗留=语言 spec:59 与根 usage-statistics:162 响应形状句待合同批,已登记)
  - D2-Python ✅(2026-11-04 交付并 review 接受:turn 纳入时建(new_turn 只产 running,started_turn 删)/终态唯一在 turn(close_turn/block_turn/stopped_turn;input 只留投递态)/排队无 turn、discard 不建 turn/restore turn 键=值校验+queued 允许无 turnId/resume_queue 由 running|blocked turn 占位;16 文件+5 新测试+5 断言同步(逐处溯源自裁决);401/257 主代独立复验=396+5。**遗留登记**:①input 启动态仍叫 accepted(合同词 included)——术语收敛另立项;②过期队首仍建 turn 失败为 deadline(合同要求直接 discarded 不建 turn)——与 §5.1.1 的偏差待裁;③restore 后未 recover 即 submit 可开新 turn(改动前既有,留档))
  - D2-TS ✅(2026-11-04 交付并 review 接受:turn 键 turn:<turnId>+键=值冷重放校验;消息补 turnId(写点对照 Python 逐点对齐,系统前缀不带);turns.get 排查清单全量改经 turnId 定位;input 补 turnId(included 时);suspendedCall 过滤键对齐 Python;6 新测试覆盖必修①-⑥+变异双杀(键回退 4 红/去 turnId 2 红);345/345 主代独立复验=339+6;断言同步 5 文件逐处理由;文档 6 文件越界按 AGENTS 先例说明保留;旧卷不可读=0.x 无迁移合规)
  - D2-Rust ✅(2026-11-04 交付并 review 接受:与 Python 形态逐点对齐(new_turn 恒 running/started_turn 删/忙时仅 queued input/提升批建 turn+绑定/close_turn 面向 turn+守卫开放 turn/terminal_changes+stage_terminal_cascade 删与 Python 同形/stopped_turn 新增);open_work_of 对照 Python branches 新形态;368/0 主代独立复验=362+6;断言同步 6 处逐处理由;0.x 无迁移合规。**S0 整批至此全部闭环(2026-11-04):12 项+E2 前置+事故恢复,基线 Python 401/257·TS 345·Rust 368 全绿**)
- [x] S0-D4 records/ 收口为记录形状唯一出处(对齐 arch_example/records/*;随 D2/D3 同批)

## S1 turn 级取消 + whenIdle(2026-11-04 立项;合同已由主代落稿,见下)

**设计裁决(主代,2026-11-04)**:
1. **turn 级取消不是新语义,是目标解析器**。停止批(stage_cancel)不变——停止决定点明 turnId 对应的 requestId、cancelled 终态写 turn、未配对调用闭合、child 级联、排队处置全复用;`Session.cancel(turnId=...)` 只是让目标解析从「活动输入」改为「turnId→turn→requestId→核对该 turn 当前开放」。三条根 spec 已立:interactive-channel:42(按 turnId 取消=同一停止批)、session-service(停稳判定与等待入口)。turnId 不存在/不属于主 conversation→nothing-to-cancel 409(与现有「无开放 turn 不是取消目标」同码,不新增校验面);已终结目标→原样返回终态(既有 _settled_cancel 语义,幂等回执由终态本身提供)。
2. **whenIdle 复用 open_work 判据(裁决原文)**,不加第二状态所有者:三语言的 branches.open_work(session)/read.rs open_work_of/TS openWork 是同一判据的两个消费者(查询+rewind),whenIdle 是第三个。空即返回;否则取当前活动 Submission 列表 await join(stop_wait) 后重数,循环。**不建持久 idle 事实、不建 waiters 清单第二所有者**——现有 _waiters(委派 wait graph)/notify 异步机制全部复用。blocked 检查点按其现有任务结算等待(等待 blocked 复活是 resume 的职责,不是 whenIdle 的);孤儿 pending attempt(活输入守卫已排除)不算未停稳。签名语言惯例:Python `session.when_idle()`、TS `session.whenIdle()`、Rust `Session::when_idle()`。
3. **S0.5 session 拆分判定为未触发**:触发器逐项核对——并行未获批(S0.9 未立项)、python session.py 854 行/rust handle.rs 881/TS 937 均未达 900 线、单批组装函数无超百行、无第二状态所有者(whenIdle 明确不建)。S1 新行为落新位置:turn 级取消参数落 session.py `cancel()` 签名(+~30 行),when_idle 落 branches.py/独立小函数(~40 行),符合 D-a 裁决「新行为一律落新文件、session.py 只自然增长」的意图——cancel 本身已有,加参数是自然增长。
4. 派发顺序:S1-Python(领跑定形态)→ S1-TS/S1-Rust(参照 Python;两任务写入面互不相交可并行)。S2(取消三参数+事务化打断)保持 S1 之后,修 cancel 后不 pump 的 bug 属 S2 不并入本批。

- [x] S1-Python ✅(2026-11-04 交付并 review 接受:`cancel(turn_id=None)` 只换目标解析——`_turn_target` 按「`_inputs` 记录绑定的 turnId」解析(复用 `_status` 既有主 conversation 判据,child/调查 turn 的 requestId 是父输入故天然不匹配),停止批/收尾路径零改动;未知/非主对话/非 interactive 统一 `nothing-to-cancel` 409,已终结目标经 `_settled_cancel` 只读返回原终态。`when_idle` 落新文件 `session/idle.py`(58 行):`branches.open_work` 第三消费者(判据与 rewind/safe-points 同源,含 closing),归零返回,否则 join attached 未 done 的 Submission(`stop_wait` 作 bound 注入避免循环导入)后重数;第二出口=仍有未收尾事实但无活动任务(blocked 检查点/closing/孤儿 pending attempt,属 recover 职责)即返回,不重数到死循环。session.py 只加 `_turn_target`+三行转发+cancel 参数,854→921 行内自然增长。6 新测试(test_s1.py,含真实委派 child turnId 反例经 RouterProtocol 现取);**主代独立复验 407/257**=401+6;变异 4 项(绕停止批/摘终止条件/不等任务/不核主对话归属)全红。主代追加对抗核验:generation session `cancel(turn_id=...)`→nothing-to-cancel、close 后 when_idle 走 closing 出口不挂起、swallow-cancel 窗口任务存活性经三步 trace 确认(挂死型由 stop_wait 上界兜底,cancel() 已等过界)。文档 4 文件(session README 两处+python README+tests README)越限按 AGENTS 先例说明(新文件介绍+状态行,合理)。**review 例外追认**:非主 conversation turnId 的拒绝码用既有 nothing-to-cancel 而非新码——符合「不新增校验面」纪律,合同条目同码)
- [x] S1-TS ✅(2026-11-04 交付并 review 接受:形态对齐 Python——`session.cancel(turnId?)` 只做目标分流,interactive 交 `InteractiveSession.cancel(turnId)`(拆 `openTurn`/`turnTarget`/`closedView`/`stop` 四个小函数,原停止批逐字搬入;`turnTarget` 按输入记录绑定的 turnId 解析),其他 kind 传 turnId 过同一次 cancel 授权后 nothing-to-cancel 409;已终结目标 `closedView` 只读回 `turnView` 原终态。`whenIdle()` 落新文件 `session/idle.ts`(56 行,`openWork` 第三消费者,`Submission.settling()` 最小查询方法,bound 由 session 注入);主代复验 351/351=tsc 干净+npm test。变异 3 项全红(②摘第二出口=挂死形态如实报告——删出口后 `await Promise.all([])` 纯微任务循环连测试定时器都得不到执行,coder 拒绝为可测性加生产让出,正确)。test/README 由主代补 s1.test.ts 行。**既有跨语言分歧登记(非本项引入)**:TS interactive 停止批**不写 `stop` 记录**(cancelled turn 终态即该 kind 的持久停止事实;`stop` 记录仅 generation/workflow/loop 路径写),Python/Rust 写 `stop`+turn 终态;`stopAddresses` 的"旧 stop 记录不点名 requestId"读侧兼容在 TS 只对非 interactive 生效。已入分歧登记,归 S2(取消三参数+事务化打断)处置——它必然重开停止批,顺带收敛)
- [x] S1-Rust ✅(2026-11-04 交付并 review 接受:**入口签名裁决追认**——`cancel_turn(turn)` 独立方法而非 `cancel(Option)`:两入口目标解析方式不同(会话级按活动项挑/turn 级只认点名),分开后解析零分支、提交段强制共用新抽的 `stop_target(record)`(`cancel()` 尾部同改,零行为变化)。`turn_target` 落 coord.rs 与 `cancel_target` 并排,归属判据=有输入绑定(真实反例:委派 child turn 与主 turn **共享 requestId**,按 turn 表解析会误停父输入,测试③钉死)。`when_idle` 落 stop.rs(不另建 idle.rs:判据/句柄/第二出口事实全部由停止路径定义,独立文件只剩一层转发——落点差异与 Python/TS 的 idle.py/idle.ts 是模块组织惯例差异,语义同构,追认)。**join 语义核实结论**:Rust `Submission::join` 无界,cancel/close 同为无界 join——取消实时性由 `dispatch` 的 `tokio::select!` + `submission.cancelled()` 分支保证,故 when_idle 与 cancel/close 同族直接 join,不照抄 Python/TS 的 stop_wait 上界(那是它们无 select 的替代手段;重复会让"等过界返回"与"真停稳"不可区分)。每轮 `yield_now()` 让出(变异②暴露的真实缺陷修正:纯计算循环占住 worker 使 timeout 失效)。`is_driving()` 最小查询。主代复验 374 全绿=cargo check --all-targets 无警告+全量。变异 3 项全红+M4(closing 计入口径)变异存活如实登记(AgentServer::close 按值消费+begin_close 私有,公开面无法分开观察"关闭已开始/已结束",等价形态已覆盖)。测试⑥的"不返回"断言用 spawn+sleep+is_finished 而非 timeout 包裹(timeout 前不轮询 future 的 tokio 语义,挂死会变测试挂死而非断言失败——正确修正)
## S2 取消三参数 + 事务化打断(F8.5b;合同早已立于根 spec,本批落实现)

**主代设计裁决(2026-11-04,依据 session-service:142/:152、interactive-channel:40、loop-channel 停止条款)**:

1. **拆成三个可独立验收的行为,不打包**:S2-a 取消的 `scope`/`queue` 参数;S2-b 事务化「打断并发送」组合入口;S2-c(仅 TS)interactive 停止批补 `stop` 记录(与 Py/Rust 收敛)。a 与 b 都改停止批,**必须串行**(不同语言内按 a→b 派,跨语言可并行)。
2. **`queue=preserve` 必须写入持久事实,否则恢复会退化为丢弃**。停止批不再 stage discards;**`stop` 记录在 preserve 时增可选字段 `queue:"preserve"`**(缺省=discard,旧记录天然按 discard 读)。恢复路径(`interactive.close_turn`/recovery 收尾)必须读同一字段决定是否丢弃队列——否则崩溃在 stop 批之后、pump 之前时,`result-unknown`/`stopped_turn` 收尾会把保留队列整批丢掉,preserve 在重启后失效。这是本批唯一的记录形状变化;三语言同字段名(语义合同,键形内部编码允许各异)。
3. **`scope` 只对 loop 有差别**:`session` 含未来触发(loop 的 `stop_changes` 入批),`current-turn` 保留调度(只收当前轮,`loop_stop` 不入批)。**缺省按 kind 保持现行语义**:loop = `session`(loop-channel:194 明令 cancel 覆盖未来触发),其余 kind = `current-turn`(两者对无调度 kind 等价)。非 loop 显式传 `session` 不得变成"拒绝新输入"这类新语义——只表示没有更多可停的东西。未知取值用既有 `invalid-input` 拒绝(公开 API 的枚举面,非新增校验特性;不新增错误码)。
4. **cancel 后必须 pump**(本轮顺带修的潜在缺陷):`queue=preserve` 会留下队列而 `cancel` 今天在 `_active=None` 后直接返回,队首永远不会启动。**pump 位置固定在 `record_stop_unknown` 之后**——`_pending_attempt`/`record_stop_unknown` 取"全局最新 pending attempt",若在 stop-unknown 记账前就 pump,新 turn 登记的 pending 会被误标 stop-unknown。顺序:提交停止批 → finish/cancel 句柄 → 有界 join → stop-unknown 记账 → pump。discard 路径 pump 是空操作(队列已空)。
4b. **等待中的 loop + `scope=current-turn` = `nothing-to-cancel` 409**(主代补裁,2026-11-04):没有当前轮可停、也不该停未来触发,与 interactive「没有开放 turn」同码同语义;不得退化成"停了调度"或"空操作成功"。`scope=session` 保持现有 `_stop_idle_loop`(只写调度 stop 并返回最近一轮视图)。
4c. **preserve 不豁免被点名 turn**:`cancel(turn_id=..., queue="preserve")` 的 preserve 只保留**其它**排队输入;被点名 turn 自己绑定的输入已是被取消目标。
4d. **不为跨 900 行做拆分**(主代补裁):session 文件拆分是独立的、行为保持的任务(design §裁决 5 D-a),排在 S2 之后;S2 只做参数化 + pump + 恢复读字段。
5. **事务化打断并发送 = 一个批次,不是两个提交**:`interrupt_and_send(request_id, content, ...)` 把「新输入接纳(queued)」与「停止批」组装进**同一批**再 append 一次,原子性由单批落盘直接给出,无需回滚。丢弃级联必须**排除新输入的 requestId**(`stage_discards` 已有 exclude 形参);否则默认 `queue=discard` 会在同一批里把刚接纳的指令丢掉。幂等键=新输入的 requestId:已存在则原样返回其 Submission,不再停第二个 turn。提交后按 §4 顺序收尾并 pump,使新输入成为下一轮。
6. **TS 停止批补 `stop` 记录(S2-c)**:TS interactive 只写 cancelled turn 终态,Py/Rust 写 `stop`+终态。今天两者因单批原子而等价,但 S2-a 引入 preserve 后,`stop` 记录是 preserve 意图的唯一载体——TS 必须补上才能表达。**实际执行:并入 S2-a-TS**(拆开会导致 S2-a-TS 无法持久化 queue,coder 判断正确已追认)。

- [x] S2-a-Python ✅(2026-11-04 交付并 review 接受:`cancel(turn_id=None, *, scope=None, queue=None)`;规范化集中到纯函数 `cancel_choices`(未知取值→既有 `invalid-input`,不新增码);`queue="preserve"` 写入 `stop` 记录(仅 preserve 写,旧记录天然按 discard 读,零迁移),恢复路径 `close_turn` 经 `_stop_preserves_queue` 读同一字段——**纯业务失败仍按缺省丢弃**(`by_stop is None` 才丢);pump 落在 `record_stop_unknown()` 之后且无分支,coder 实测纠正了我给的失败机制(不是"标错对象"而是"漏标":新 turn 先登记 attempt 会让 `_pending_attempt` 的单键扫描答"无待收尾"),docstring 已按实测改写;`stage_discards(..., keep=())` 形参就位(S2-b 直接用);等待中 loop + `current-turn` → `nothing-to-cancel` 409 按补裁实现。**主代独立复验 413/257**=407+6,6 项测试逐条过。变异 8 项全红(preserve 仍丢/去 pump/恢复不读字段/recover 不 pump/等待 loop 忽略 scope/loop 缺省改错/提前 pump/workflow 忽略 scope),其中"loop 缺省改错"由**既有** test_loop.py 转红=缺省语义有存量保护。**主代对抗追加 4 项探针**:未知枚举两向 invalid-input、generation 双 scope 等价且 queue 字段照写、`cancel(turn_id, queue=preserve)` 的 r2 正常晋升完成、preserved 过期队首仍以 deadline 收尾不挂起。**登记(非本项引入,可达性升高)**:Python `resume_queue` 晋升前不查期限(TS `startNext` 查),故过期队首会建 turn 再 failed/deadline——即 D2 遗留②,preserve 使其更常触发;合同 §5.1.1 要求"过期项直接 discarded 不创建 turn",裁决仍待定,本批不擅自改)
- [x] S2-b-Python ✅(2026-11-04 交付并 review 接受:`interrupt_and_send(*, request_id, content, turn_id=None, scope=None, queue=None)`;**一次 append** 合并"接纳批+停止批",原子性由 Journal 每批整行的既有语义直接给出(无需回滚);重组为 `_stage_stop`(只组装不提交)+`_apply_stop`(提交+镜像),`cancel` 复用同两段零行为变化;`stage_cancel`/`stage_discards` 增 `keep`/`pending` 透传——`pending` 让级联看见本批新接纳记录(此时还不在投影里),`keep` 再排除它,coder 把二者的依赖关系写进 docstring 并如实报告"单去 pending 是等价变异"(`keep` 的变异可杀);空闲退化走 `submit` 现成路径且不写无目标的 stop(否则 `stopped_turn` 会反拒新输入自己的结果)。**主代独立复验 417/257**=413+4。变异 8 项:7 红 + 1 等价(上述,论证成立)。**主代对抗追加 3 项**:busy generation 退化后 `input-limit` 409 且零写入零 stop;合并批真实写失败(`record-too-large` 1.2MB)时 stop 与 input 均未落盘、旧 turn 仍 running=原子性实证;`cancel` 经重构后行为不变(全量既有 413 项)。**裁两处提请**:①`self.check("cancel")` 保持在幂等短路之前——被拒绝的停止不得静默降级为纯接纳;空闲形态多要一次 cancel 授权是**正确方向**(控制入口按控制动作授权),且与 §4c"preserve 不豁免被点名 turn"同族;若将来合同要求空闲路径与 submit 完全等价,再移一行。②容量判据按"本批效果"——`discard` 时整队同批丢弃,新输入是唯一占位者,用旧队列长度拒绝会在"队满但正要清空"时误报;`preserve` 时按留下后的队列判。两点均写入 README 说明)
- [x] S2-c-TS:interactive 停止批补 `stop` 记录 — **已并入 S2-a-TS 完成**(见上)
- [x] S2-a-TS ✅(2026-11-04 交付并 review 接受:**S2-c 已并入本项**——不补 `stop` 记录就无法持久化 queue,故一次做完:`stop(turn, queue)` 现在写 `{status, requestId, requestedAt, queue?}` + cancelled turn 终态 +(discard 时)丢弃 + 委派收尾,一次 `commit`;`stopPreservesQueue(requestId)` 是**唯一读取入口且要求点名本输入**(比 Python 的 `_stop_preserves_queue` 更严——旧无 requestId 的形状不得据以保留,方向正确);`cancel(turnId?, options={})` + `cancelChoices` 纯函数(未知枚举→既有 `invalid-input`);`cancelSingle(scope)` 按 scope 取 `stopChanges()`/`terminalChanges(stopped)`;`recover()` 读已保存决定并收尾后推进;新增 `resumeQueue()`(**过期队首在此丢弃并发布 waiter**,与 Python 的既有偏差相反——TS 侧本来就对);推进在 `join`→`recordStopUnknown` 之后,变异⑨证实该顺序可观察。**主代独立复验 357/357**(走真实 `npm test` 门禁,非私有 outDir 替代)。变异 9/9 全杀,无等价变异。**主代对抗探针**:preserve 后 `stop.queue==='preserve'`、`input:r2` 由 queued→included→completed、被停 attempt 未污染新轮。**登记**:`discardQueued` 未加 keep 形参(coder 判定本项无调用方,加了是死参数;S2-b-TS 引入 pending 时一并加——接受);`typescript/test/README.md` 补 s2.test.ts 一行(主代);`typescript/openspec/specs/native-runtime/spec.md:157` 措辞待批内同步)
- [x] S2-a-Rust ✅(2026-11-04 交付并 review 接受:`CancelOptions{scope,queue}` + `CancelScope`/`QueueChoice` 枚举 + `resolve_cancel` 纯函数,`Default` = 现行语义;**未知取值由类型表达,不需要运行期校验**——与 Py/TS 的 `invalid-input` 是同一约束的更强形态,追认;`PRESERVE` 字面值 + `stop_preserves_queue(stop)` 是写侧/读侧同一份依据;`coord.rs` 的豁免以 `by_stop.is_some() && stop_preserves_queue(...)` 为条件(纯业务失败即使日志残留 preserve 决定也照旧丢弃,由场景③反方向断言钉住);`stop_target` 的 `pump()` 在 `record_stop_unknown()` 之后并注释了首插序理由;`workflow::stage_cancel` 按 scope 分流;`handle.rs` 的 `recover()` 收尾后补 pump(与 Py 同落点);既有 8 个测试文件 27 处调用点补 `CancelOptions::default()`、`batch.rs` 2 处单测夹具补 `QueueChoice::Discard`——**零断言修改**。**主代独立复验 380**(=374+6,22 个 target 全 ok,0 failed)。变异 5/5 全杀,无等价变异;其中变异②首轮表现为"场景①挂死",coder 把两处队首等待改为 `timeout(2s)` 使失败成为断言而非挂死(silent-death 纪律的正确应用)。**登记**:Rust 的"provider 吞掉取消仍交迟到结果"不可达(`dispatch` 的 `tokio::select!` 直接丢流),故场景①断言改为"停止批+终态+不被丢弃+提升跑完"、场景②断言写账——三语言的可观察差异属执行模型差异,已写入 README 与 tests 文件头)
- **S2-a 三语言闭环(2026-11-04):Py 413/257 · TS 357 · Rust 380,主代独立复验全绿;S2-b 三语言实现待续**
- [x] S2-b-TS ✅(2026-11-04 交付并 review 接受:停止批拆三段 `stageStop`(只组装)/`commitStop`(一次 commit + 镜像,**无 await**)/`settleStop`(取消→有界 join→`recordStopUnknown`→最后 `resumeQueue`),`cancel` 复用同三段零行为变化;`Session.interruptAndSend(requestId, content, options & {turnId?})` 顺序 = `check('cancel')`→幂等短路→`validateInput`→`cancelChoices`→kind 分流;合并提交落 `InteractiveSession`(与既有 `submit`/`cancel` 的委派形状一致,避免开 6 个新公共方法——追认);`discardQueued` 增 `keep`/`pending`。**主代独立复验 361/361**(真实 `npm test`)。变异 10 项:8 红 + 2 **等价**(单去 `pending`、两者都不传——TS 的级联遍历已提交队列,新输入不在投影里,故"排除本输入"实际由**单批 + Journal 同批重复 id 守卫**兜住;候选=已提交+本批显式传入,`pending` 是让 `keep` 成为真实约束的前提)。⑥/⑧ 两个变异确认 `check` 必须在幂等短路之前。**主代对抗探针**:单批含 stop+input:x+r2 丢弃、`input:x` 状态序列 `queued→included`(从未 discarded)、最终 completed。**登记(真实缺口,非本项遗漏)**:TS **根本没有 `maxQueuedInputs`/`queue-full`**(L 系列已登记),故验收第 2 项后半改用"非法 queue 枚举 + cancel 授权被拒"两种提交前拒绝覆盖同组断言——补它要新增公开 limit + 新错误码,与本批"不加新错误码"冲突,coder 判断正确已追认)
- [x] S2-b-Rust ✅(2026-11-04 交付并 review 接受:`commit_stop` 拆为自由函数 `stage_stop`(锁内组装,不 append)+ `apply_stop`(append+镜像+发布),两条入口共用 `abandon`(提交→finish/cancel→join→`record_stop_unknown`→`pump`);`interrupt_and_send(request_id, content, options, turn)` 的目标解析、退化判定、组批、落盘**全在同一把锁内且中间无 await**——比 Python/TS 更自然的原子性来源(Journal append 本就在锁内)。**比另两语言更严谨的一处设计(追认)**:`admission(..., active)` 的槽位判据提为**显式参数**,`submit` 自己按 `state.active.is_none()` 算、`interrupt_and_send` 恒传 `false`,理由=运行期镜像冷重放不重建,让 `admission` 再推一遍会让同一事实在两处得到不同答案;`has_open_turn` 用 `OPEN_TURNS`(含 blocked),故 blocked 目标产出"忙"而非"空闲退化"。**主代独立复验 384**(=380+4,两次独立跑均 0 failed)。变异 7 项:6 红 + 1 等价(交换批内接纳/停止顺序——一批是一 JSONL 行、镜像按 id 分派,顺序不改投影);②③④ 初版曾因测试无界 `wait()` 表现为挂死,已全部改 `tokio::time::timeout`(silent-death 纪律的正确应用)。**主代核实**:`block_turn` 不清 `state.active`、`apply_one` 不重derive,任务书里的 blocked 疑点不成立,已提前回传避免 coder 走偏)
- **S2 三语言闭环(2026-11-04):Py 417/257 · TS 361 · Rust 384,主代独立复验全绿**

### S2 异构 review 面板(2026-11-04,用户指令:每阶段排多模型 review)

三路并行:claude-opus-4-8(架构 lens)/ qwen3.8-flash(合同符合性 lens)/ deepseek-v4.1-flash(对抗性运行时实验 lens)。

**已由主代独立反证确认的发现:**

- 🔴 **C2(阻塞,合同违反 + 真实可达):过期保留队首被晋升并建 turn**,违 `05-conversations §5.1.1`「过期项直接 discarded,不创建 turn」。
  - **Python 确证**:构造"stop 批已落盘(preserve)+ r2 仍 queued 且已过期"的磁盘状态 → 重启 `recover()` → r2 变 `accepted` 并带 `turnId`,即**创建了 turn**。路径完全走公开 API(取消 → 崩溃 → 超过期限 → 重启恢复)。
  - **Rust**:`queue_head`(`coord.rs:254`)直接返回首条 `queued`、`promote`(`:225`)无期限检查,对 `deadline|expired|expire` **零命中**——代码事实与 Python 同构。但**公开 API 无法构造"运行轮不过期、排队项过期"**(期限来自 channel、对所有输入相同,后到者的期限总更晚),故该路径在 Rust 侧是否可达取决于"崩溃后恢复"这一形态(与 Python 同)。**opus 主张"Rust 也违反、台账只登记 Python 是漏记"——登记成立**,但需一并修。
  - **TS 正确**:`startNext`(`interactive.ts:104`)先 `if (expired(input.deadlineAt))` 丢弃并继续扫描。
  - **可达性因 S2 升高**:`queue=preserve` 让队列停留更久,跨越期限的概率显著上升。
- 🟡 **C3(非阻塞,跨语言分叉):`cancel` 的枚举校验与授权次序不一致**。Python/Rust 先 `check("cancel")` 再规范化;TS 先 `cancelChoices` 再在下游 `check`。故"无取消权 + 非法枚举"时 Py/Rust 返回授权错误、TS 返回 `invalid-input`。合同未规定次序;**倾向授权先行**(不处理未授权请求),但需先确认是否有既有测试固化 TS 次序。
- 🟡 **C4(非阻塞,跨语言分叉,疑似 S2 前既有):TS `cancelSingle` 在 `join` 后缺 `recordStopUnknown()`**。Py/Rust 对所有 kind 在 wait 上界后显式写 `stop-unknown`;TS 单输入 kind 仅依赖 generation 驱动的协作钩子(`generation.ts:89`),若 provider 忽略协作取消且 `join` 超界,可能永久留 `pending` attempt——影响 `whenIdle` 的孤儿判定。

待另两路评审返回后统一裁决(是否本批修、拆成几个修复任务)。

### S2 review 裁决与分离(2026-11-04,主代逐条反证后)

**A. 本批必须修(已派)**

- **R1 = E1(c) 恢复丢弃保留队列**(deepseek 实测 + 主代真 SIGKILL 复现):`queue=preserve` → 崩溃在"队首已晋升、未派发" → `recover()` 把该轮判 `failed/result-unknown` 并**按缺省丢弃仍排队的输入**。违「不得因为重启或收尾路径重新按缺省值丢弃已被要求保留的输入」。根因:`close_turn` 的豁免要求 `stopped_turn(current)` 命中,即 stop 必须点名**被收尾的那个** turn;而 preserve 停下的是 r1、被收尾的是 r2。修法=**只在崩溃中断收尾路径**读"仍有效的 preserve 决定",纯业务失败照旧丢弃。三语言同构,Python 领跑。
- **R2 = E3 镜像失败后重放写第二份 stop**(deepseek 实测 + 主代复现):`append` 成功、镜像阶段抛异常 → Submission 尚未登记 → 同键重试**再写一条 stop 批**(2 条)。违「同幂等键重放只返回原句柄」。Rust 已正确(锁内 append→登记无可失败点),Py/TS 待修。
- **R3 = TS `cancelSingle` 缺 `recordStopUnknown`:裁定为「无需修复」(主代先判"要修",被 drive 结构反驳后撤回)**
  - opus 指出 TS 单输入 kind 的 `join` 超界后不写账,Py/Rust 所有 kind 都写。我据此派了修复。
  - **coder 用实测反驳**:`core/model/attempt.ts` 的 `runAttempt` 用 `Promise.race([consume(...), aborted(controller)])`,`cancel()` 一 abort 就抛 `AttemptAborted('cancelled')`,驱动在 ~5ms 内结算 → `join` 返回 true → `policy.cancel` 钩子已写 `stop-unknown`(探针日志 `join -> true in 5 ms`,attempt 为 `['pending','stop-unknown']`)。
  - **主代复核**(按"对齐保证、不按代码形状对齐"的判据,与 Rust 那次同一逻辑):`core/execution/workflow/run.ts:18-26` 的 `bounded()` 把宿主 `advance` 的 promise 与 abort race,注释明写"host callback may park on its own await; the stop bound ends that wait";`readOutput`(`workflow/context.ts:110/219`)与 `initial`(`workflow.ts:45-47`、`loop.ts:95`)**都是同步调用**,无 await。故 TS 三 kind 的每条 await 都在 race 内,`join` 必有界返回。
  - **结论:加超界兜底是多余防护**,已删。保留新增的 generation 用例(它验证既有协作钩子的真实行为),但注明它证明的是钩子而非兜底。
  - **审计价值**:这是"跨语言对齐"最容易犯的错——看到 Py/Rust 有某行、TS 没有就判缺失,而实际是两边的**驱动模型不同**(Rust 靠 `tokio::select!`,TS 靠每点 race,Python 无 race 故真需要上界)。后续跨语言 diff 必须先问"这个保证由哪一层提供"。
- **R4 = 验收缺口**:`turnId + queue=preserve` 组合无入库测试;`append` 写失败原子性无仓库测试;"按原接纳顺序晋升"无断言;`test_s2.py` 的 `_attempt_history` 在 224/235 行**逐字重复**(后定义覆盖前者)。
- **R5 = E1(c) 在 TS/Rust 的对应修复**(qwen 的 U1 发现,主代核实):TS `recover` 的 `stopPreservesQueue(requestId)` 与 Rust `coord.rs` 的 `by_stop.is_some() && ...` 同形,都要求 stop 点名**正在收尾的**输入;E1(c) 形态(stop 点名 r1、收尾 r2)下两者都会丢弃保留队列。**TS 现有测试 `s2.test.ts:451-454` 把 `discarded/result-unknown` 钉成了期望值——那是错误行为,须连测试一起改。** Python 已由 R1 修正;TS/Rust 待派。
- **R6 = AGENTS.md 门禁命令缺陷**(qwen 实测,主代复现):`cd typescript && npm test` 在默认 PATH(Node **v22.12.0**)下 **59 pass / 32 fail**,原因是 `src/storage/lock.ts` 用 `node:sqlite`(Node 24+ 内置),而 `package.json` 的 `"test": "npm run build && node --test dist/test/*.test.js"` 不带 flag。必须 `PATH=/opt/homebrew/bin:$PATH`(Node **v26.12.1**)才全绿。**这是文档缺陷**:AGENTS.md 写的验收入口在本机默认环境是红的,会被误读为代码回归。待修 AGENTS.md 或 package.json。

**B. 判定"不用改"(已反证,不得加防护)**

- **preserve 读侧点名差异**(opus/qwen 的 C3):TS `stopPreservesQueue` 要求点名本输入,Py/Rust 只看字段。
  - 我**先判"不可达、不加防护"**——理由是只有点名了输入的停止决定才可能写 `queue` 字段。
  - **该判断被 qwen 证伪(2026-11-04)**:不可达只在 `close_turn` 的**正常终态**路径成立;在**崩溃恢复**路径上,stop 点名 r1 而正在收尾的是 r2 的 turn,`stopAddresses(r2)` 为 false → TS 丢弃保留队列。而 Python 的 R1 修复(`interrupted` 豁免)恰恰在这一路径保留。**两语言行为相反**。
  - **结论:这不是"加防护",而是 E1(c) 修复在 TS/Rust 的对应物。** 已转为待修项(见 R5)。教训:判断"不可达"必须先枚举**所有**调用路径,不能只看主路径。
- `keep`/`pending` 的等价变异、Rust 枚举替代运行期校验、`interrupt_and_send` 的 `queued` 位置:均已裁定。
- C11(loop `scope=current-turn` 保留调度与"取消后不复活"是否冲突):**不冲突**——该句主语是 session 级取消。合同文本缺限定语,属文档补充,不是代码缺陷。

### S2 review 修复闭环(2026-11-04)

| 项 | 语言 | 结果 | 复验 |
|---|---|---|---|
| **R1** E1(c) 恢复不得丢弃保留队列 | Python | ✅ `_keeps_queue(session, by_stop, interrupted)` 三分支；`fail_input(..., interrupted=True)` 仅 `recover()` 传 | 主代 418 |
| **R5** 同上（TS） | TS | ✅ `FinalizeSource='judged'\|'interrupted'`，`stopPreservesQueue(requestId, source)`；**并改掉把错误行为钉成期望值的断言**（原 shape three 断言 `discarded` → 改为 `completed`），另拆出一条"judged 失败仍丢弃"的正方向 | 主代 364 |
| **R5** 同上（Rust） | Rust | ✅ `Finalize::{Judged, Interrupted}` + `keeps_queue(stop, by_stop, finalize)`；`close_turn` 3 个直接调用点 + 3 个经 `fail_input` 的上游全部核对，仅 `handle::recover` 传 `Interrupted` | 主代 385 |
| **R2** E3 幂等：append 后立即登记句柄 | Python | ✅ 拆 `_mirror_stop`（纯镜像）；append → 登记 → 镜像。**明确否决"查 journal.records"方案**：与 restore 判据不完全同，会让同进程与跨进程重放行为分叉 | 主代 420 |
| **R4** 业务失败 vs preserve 的覆盖缺口 | Python | ✅ 走**真实执行链**（provider 抛 `ModelError`）而非白盒直调；精确变异"只把 `return True`"此前存活，现转红 | 主代 420 |
| **R3** TS 单输入 kind 的 stop-unknown | TS | ✅ **判定无需修复后撤回**（详见上节） | 主代 362 |
| **R6** AGENTS.md 门禁命令缺陷 | 文档 | ✅ 补 Node ≥24 说明与 `PATH` 前缀；实测默认 Node v22 下 32 项 `ERR_UNKNOWN_BUILTIN_MODULE` 假失败 | 主代复现 |

**三语言终态**：Python **420/257** · TS **364** · Rust **385**，全部主代独立复验绿。

**本轮的两次自我纠正（记入方法论）**：
1. **"按代码形状对齐"被"按保证对齐"推翻**（R3）：看到 Py/Rust 有某行、TS 没有就判缺失，而实际是驱动模型不同。后续跨语言 diff 必须先问"这个保证由哪一层提供"。
2. **"不可达"判断被证伪**（preserve 点名差异）：我只枚举了 `close_turn` 的正常终态路径，漏了崩溃恢复路径，导致一度把 E1(c) 的 TS/Rust 副本判为"不需修"。**判断不可达必须枚举所有调用路径**。

**仍未闭合（已登记，非本批）**：过期队首建 turn（Py/Rust，§5.1.1）、TS 无 `maxQueuedInputs`、loop 取消回执形状缺 `cancelRequested`、空闲/未首次提交时取消 loop、steer 与 delegation:136 的合同冲突、`turnId+queue` 组合测试（T2）、`append` 写失败原子性测试（T3）、"按序晋升"断言（T1）、session 文件超 900 行（D-a 触发器已命中，`interrupt_and_send` 落错位置）。

| 项 | 事实 | 处置 |
|---|---|---|
| 过期队首建 turn | Py/Rust 晋升前无期限判断(TS 有);违 §5.1.1。**既有违约,preserve 升高可达性** | 独立任务;qwen 指出这在三语言验收里构成"已知未收敛仍交付",须显式登记 |
| TS 无 `maxQueuedInputs`/`queue-full` | L 系列已登记 | 保持冻结(补它需新增公开 limit + 新错误码) |
| loop 取消返回 `{sessionId,status:"stopped",cancelRequested:true}` | 三语言一致不返回该形状;现有测试反而钉住了不符形状 | 独立合同-实现对齐项 |
| 空闲/未首次提交时取消 loop | 三语言都拒绝;合同明写"包括空闲及尚未首次提交时" | 独立行为项 |
| steer 退化条款 | 与 `conversation-delegation:136`(未消费消息不流入下一主输入)**方向冲突**;steer 未交付故无代码路径 | 根合同内部冲突,待 S5 立项时一并裁定 |
| **session 文件超 900 行** | Py `session.py` **1058**、TS `session.ts` **1040**,S2 各 +166/+85;`interrupt_and_send` 是**新行为**却落在既有文件,偏离我自己的 D-a 裁决("新行为一律落新文件") | **主代承认偏移**;D-a 拆分是独立的行为保持任务,stop 家族 320 行可整族迁出(Py 应回落至 ~738 行)。排在 S3 之后或与并行实测同批 |
- **S1 三语言闭环(2026-11-04):基线升至 Python 407/257 · TS 351 · Rust 374,主代独立复验全绿;新基线为 S2 起点**

- 后续顺序(已批):S0.5 session 拆分(触发器制:并行获批时先行/900 行/百行函数/第二状态所有者)→S1 turn 级取消+whenIdle→S2 取消三参数+事务化打断(修 cancel 后不 pump)→S3 时间线接线+分支读路径→S4 records/closure 派生判据+压缩覆盖调查/loop→S0.9 并行原型实测(阈值 1.5×/1.2×)→S5 steer/inject(三轮讨论定落地)→S6/S7 按实测→S8 后台委派;D-b 循环收编 S4 后按三判据

- [x] F1 generation 最小闭环 — ✅三语言(2026-11-02):Python 7p/TS 9p/✅Rust(116p;design-f5 自查全勾;截断边界更精确) 21p;均自验绿,Rust 交叉 review 派发中
- [x] F2 持久化与恢复 — ✅三语言:Python 12p/TS 14p/Rust 29p;Rust 锁=std try_lock(合同级优于任务书方案,采纳)
- [x] F3 错误与停止 — ✅三语言:Python 20p/TS 35p/Rust 39p;F4 补:Python 38p✅/TS 42p✅/Rust 87p✅
- [x] F4 interactive — ✅Python(38p;取消级联 discarded 按 spec;与 P0 并行合流干净)/ ✅TypeScript(35p;同语义独立实现)/ Rust
- [x] F5 工具 — ✅Python(66p;实现完整,汇报步死亡经主代验收:16 工具测试+README 详尽)/ ✅TypeScript(52/52;design-f5 自查表逐条;单批原子/attempt 按 requestRef 两处声明偏离)/ Rust
- [x] F6 workflow — ✅Python(80p;checkpoint+requests 缓存)/ ✅TypeScript(94p 全套,21 项 workflow;checkpoint+requests 缓存+隔离 conversation 调查;单批原子使被打断调查不留部分 call 记录)/ ✅Rust(131p;17 场景=Python 14 对齐+3 补强)
- [x] F7 委派 — ✅三语言:Python 91p/TS 112p(F7b 补 workflow 接线;恢复不续等调查记 L)/Rust 160p
- [x] F8 loop — ✅Python(133p;假时钟 14 场景;变异全杀;顺带修 workflow/loop 空 session 重开 corrupt)/ TS / ✅Rust(215p=90 单元+125 集成;`tests/loop.rs` 十七场景=Python 十四对齐+同批持久性/定时接纳授权/执行中 blocked 三条补强,假时钟经 crate 根 `Clock`/`use_clock` 注入;14 项变异杀 13,存活项是 terminal 批的 `stoppedAt` 早退守卫——停止批同批已清 active,该分支按构造不可达的等价变异;next_after 严格晚于收尾、成功/失败/blocked 三路推进调度、轮命名空间、close 撤唤醒、恢复跳过已到点、迟到取最近点、提前到达不接纳、execute 复查、受阻不重试均必红;偏离:Rust `LoopChannel` 暂不声明 `delegation`,见下条 F7b-Rust)
- [x] F7b-Rust 同构补强(后续单独任务):workflow/loop 调查作为委派父方的级联闭合与恢复收养,并为 `WorkflowChannel`/`LoopChannel` 增加 `delegation` 声明。现状:Rust 委派只挂在 `InteractiveChannel.delegation`,`WorkflowChannel` 无该字段,`session/workflow.rs` 的闭合不做 child 级联;Python/TS 已先行接线。根因是 F7 的 Rust 遗留,不是 loop 调度的限制。——2026-11-10 落地:LoopChannel delegation 声明+loop 轮委派接线(全量 1065/0,父代亲验 lib406/loop21/decl9)
- [x] F9 timeline(合同 design-f9-timeline.md)
  - [x] F9-1 Python 记录层 ✅(records/timeline.py;165p=141+24;17 守卫变异全杀;归属裁决=seq 集合非窗口,含 A4 反例)
  - [ ] F9-1 TS 记录层 ✅(见上 F11 节)
- [x] F9-1 Rust 记录层 ✅(**我误判死亡**:实现在 records/timeline/ 子模块 1149 行 38 文件内测试,15:47-16:10 落盘;我按模块文件 grep 函数名得 0 误判并重派;重派实例拒覆盖、仅 3 处文档校正、280p+12 变异 /tmp 副本验证;A4 反例在 index.rs:198)
  - 裁决:记录层测试留**文件内**(records 是私有模块,crate 根公开面固定;独立集成测试需公开 records=改公开面契约,另议;既有惯例 checkpoint/loop 同)

  - [x] F9-2 Python ✅(**架构 agent 核验后接受,无人报告**):branches.py 351 行(safe_points/rewind/open_work/has_open_work/_commit/_replayed);3 公开码+capabilities.rewind 按 kind;单批提交/幂等回执/忙时七源/blocked≠收尾;384p+250 subtests
    - review 记录:原则逐条通过(一个行为/无校验特性/无过度防御/复用记录层/KISS/文档同步);**主代一度误判 _current 无 timeline 情形**,核对测试 782 行后撤回(分支不存在先命中 invalid-branch-id,正确)
  - [x] F9-2a Rust ✅(Session::safe_points 只读查询;OpenWork 七计数取数函数供 F9-2b 复用;19/19 变异;343p;**item=记录形状裁决已入 design 七之三**)
  - [x] F9-2b Rust rewind ✅(branch.rs 190 行+5 项;349p;6/6 变异;**review 接受 2026-11-03**:复用 open_work_of/records 层、createdSeq=本提交、整对比较、锁内单快照资格复核、无夹带校验;轻微差登记 A18)
  - [x] F9-2 TS ✅(session/timeline.ts 384 行+6 项;tsc 干净;324/324;**review 接受 2026-11-03**:检查顺序 kind→操作id→head形状→授权→重放→current→point→busy,同步提交边界,孤儿 attempt 规则与 Python 同构;既有断言变更仅 interactive.test.ts view+capabilities,design-f9 §六裁决在前)
    - **createdSeq 跨语言修正(2026-11-03 主代直接改,三语言闭环)**:TS records/timeline.ts `checkedBase` 删除 `createdSeq > head.seq` 错误夹逼(只留 `base.seq <= createdSeq`;根合同「B 的 head 仍为 A3」——分叉提交 seq 6 晚于所继承 head seq 3 合法且必然,注释参照 rust checked.rs:183);TS session fork 的 createdSeq 由截点 node seq 改为回执 `commitSeq`(对齐 Python `_commit`/Rust);测试同步(records 删 'created late' 变体、commands 两断言改 receipt.commitSeq);TS+Python 语言 spec 旧条款"`createdSeq` 落在 baseHead 与 head 之间"同步改写;两处 README 措辞同步;tsc+324/324 复验
  - [ ] F9-3 读路径过滤+continuation 三语言(design-f9 §四;**核实项**:Rust `open_work_of` 只数 `input:` 记录不数 `state.active`,已接纳未落 turn 的活动输入可能漏判忙源,本项落地时核实)
    - **⏸ 全链冻结(2026-11-03 用户指令)**:用户将给出三层控制架构(Execution `cancel()/whenIdle()` → Delivery `followup()/steer()/inject()` → History `Durable Inbox + Session Event Log + deriveMessages()`),含 turn/step 划分与异步并发推理/工具执行——F9-3a/b/c、F10-2c(step 闭合)、F8.5b(取消三参数/事务化打断,属 Execution Layer)、F10-2 TS/Rust(依赖 History 读路径)全部**停止派发,待完整设计到达后按其重定边界**。已派出的 F9-3a Python 在读题期杀停(仅孤儿 helper 落盘,已清除,390 绿复验);F9-3b-0 journal origins 在动手前杀停(journal.py 零改动)。design-f9 §七之四 归属机制裁决保留为候选输入,新设计若改 History 层(deriveMessages)则按新设计重推
    - **设计到达时的评估清单**(对照已交付面,逐项可证伪):①`deriveMessages()` 与既有 `message:<cid>:<index>` 物理消息记录的关系——派生视图覆盖还是替换存储形态;若替换,重放/压缩(`closed_range` 消费物理列表)/F9-2 rewind 的"A4 不进入 B"判据如何重表;②turn/step 划分与今天已交付的 turn 记录(`turn:<requestId>` 状态机)及上午 step-closure 裁决的关系——取代、确认还是分层;③Durable Inbox 与已交付 inbox:`<messageId>` 投递记录、F8.5a-P 五段投递(定位→授权→接纳→唤醒→claim)的合并或叠加;④`cancel()/whenIdle()` 与既有 stop 三态(stop-wait/stop-unknown/cancelled)与 `Session.closing` 的映射;⑤异步并发推理/工具执行对单批原子提交边界(F9-2 rewind 的同步无 await 串行边界依赖它)的冲击;⑥followup/steer/inject 三入口与 queue/steer 既有缺口(已知限制里的 steer/interrupt 未实现)的对应
  - [ ] 补公开码 invalid-branch-id/invalid-head/stale-branch(util/codes)
- [x] F10 压缩(合同:08-context-budget §8.5;两层拆分 F10-1 规则/F10-2 触发提交)
  - [x] F10-1 Python ✅(compaction.py 316 行 23 纯函数;198p=165+33 断言零改;14/14 变异杀;§8.5 承担三分表:选区/校验/记录=本层,重估下降/标记同批/两次尝试=F10-2,替换块投影=F9-3)
  - [x] F10-1 TS ✅(重派交付:compaction.ts 399 行纯函数;32 项;15/15 变异;与 Python 逐函数对齐;§8.5 承担/未承担清单清晰)
  - [x] F10-1 Rust ✅三派交付(compaction.rs 665 实现+34 文件内测试;315p=281+34;24 变异 23 杀+1 等价(BTreeSet 序)如实;/tmp 副本协议;estimate_input_tokens 首调用方=A9 半解)
    - 例外登记:模块 538 代码行>400(纯函数层/单函数<50/先例 checked.rs 539/拆子目录未授权)——纪律首个登记例外
    - [ ] A17 摘要章节识别三语言分歧(Rust 整行匹配更严,# 与标题分行即拒;Py/TS 正则跨行;方向拒而非纳,保守可接受;统一口径归对齐批)
- [x] 事故记录 ✅已定位(他 agent):变异摘除环检测守卫→依赖测试无限循环(97G/104.8G);超时被误读为重跑;中断跳过恢复污染后续。纪律已加「变异测试协议」:隔离副本变异、摘终止类守卫必带 timeout+ulimit、超时=停止信号
  - [x] F10-2a Python 触发与提交 ✅(core/execution/compaction.py 217 行+6 项;390p;**review 接受 2026-11-03**:复用 F10-1 全部规则函数、无新增校验面/公开码、`_start`(标记+range+摘要请求)与 `_adopt`(adopted+replacement)两个同批提交、采纳前 `input_settled` 复查;接线=round.py:35 单点,README 已如实记录边界)
    - **已裁决(2026-11-03 用户)**:非"调查分段/checkpoint 边界/接受不压缩"三选一;裁决=workflow/loop 底层与 interactive 共用同一套 turn(episode)/step(模型轮)边界概念,压缩一致。事实链:调查对话单集存活(隔离是 workflow 既有特性)、loop 轮按轮隔离,interactive 主对话跨集累积故可压缩;三 kind 的 turn/step 底层本同构,缺的是 **step 闭合**——episode 内已完成模型轮在后续轮派发时即视为已闭合,可与已终结 turn 同等进入 `closed_range` 覆盖,三 kind 同一规则、无 kind 特判
  - [x] F10-2c step 闭合统一：S3/S4已在共享合同下解除旧冻结并交付，三语言验证见本页顶部；下面保留旧阶段事实，不改写当时验收。
    - 登记:H=0 与保留尾部 B/4 为常量(可配置属 definitions/ 装配层变更);`context-overflow`(服务端返回)走既有模型错误路径,未接压缩链
  - [ ] F10-2 恢复续做（中断摘要的续采样，独立后续项；S4仅验证显式workflow检查点恢复，不宣称续采原摘要）
  - [x] F10-2 TS/Rust 触发与提交：S4已完成固定History、阻塞摘要、当前read/execute、原子采用及真实分发消费，证据见本页顶部。
- [x] A13 attempt 持久 finalFields(**三语言同缺**,spec usage-statistics:28 明文"每个 attempt SHALL 保存已观测 usage 和 finalFields";wire 层三语言都产出 finalFields,投影层 Python/TS 都读它,但无写入方)
  - [x] A13-Python ✅(273p;_observe 折叠 usage 按字段覆盖+finalFields 并集;非空才写;同批天然;7 变异杀;spec 逐句对照)
- [x] **A13-P1 裁决修正(实现推翻原裁决,2026-11-03)**:attempt 键合同 = `attempt:<requestRef>:<number>`(spec usage-statistics:62/64-67 重试聚合要求;journal records[id] 后写覆盖使 `attempt:<ref>` 在重试时静默少计,比现状更危险;A13-P1 实例正确停手并还原,273p 基线保持)。number 现三语言硬编码 1(重试循环未实现)=前向合同。
  - 写侧单点:python session.record_attempt / ts session/interactive.ts / rust session/handle.rs——键由 (reference, attempt.number) 构造,调用方不改。
  - 读侧:ref=键去前缀后按最后一个 ':' 切;键 number 与 value number 不符→corrupt;UUID/ref 不含 ':'(python util/ids.py)拆分安全,ref 形态变化需再议。
  - [x] A13-Python 写侧 ✅(2026-11-03 交付并 review 接受:393/255 主代独立复验=基线 390+3;唯一构造点 `session.attempt_key(ref, attempt)`,record_attempt/commit_sample 两写点切换、同批不拆;读点全量排查零受影响(snapshot.parse_attempt_key 键身份读侧**已存在**,usage/activity 经其索引,_pending_attempt/branches._source 前缀相容,restore 不索引 attempt);零断言变更(仅失实 docstring 修正);判别力 3/3。**至此 A13 写侧三语言闭环**(TS=A13-TS1+TS2,Rust=A13-R1,Python=本项);读侧 TS 全有、Python=snapshot 已有、Rust=F11-1 时按合同)
    - **前置约束登记(重试循环实施时必办,本项观察)**:compaction `_sample` 以同一 `summary_ref`+硬编码 number 1 重试两次 → journal 同 id 多行互相覆盖(pending,failed,pending,failed)。重试循环引入时 number 必须递增(每次尝试换 number 或换 ref),否则按 number 聚合的 usage 语义不成立
  - [ ] A13-P1-Python 剩余:request 键身份——`request:<ref>` 键已含身份,但 snapshot 现按 `value.requestRef` 索引而 build_request 不写该字段 → 真实链路 corrupt(仅手工夹具自洽);补写该字段或改按键索引;A13-P2(读取边界)已由 snapshot.parse_attempt_key 覆盖
  - [x] A13-TS1 ✅(records/attempt.ts 唯一构造点+parseAttemptKey+混键裁决(新键优先/旧 pending 取代/双终态分歧 corrupt);interactive.ts 写新键;usage/activity 适配;251p;恢复路径核对通过)
  - [x] A13-TS2 ✅(2026-11-03 交付并 review 接受:session.ts 三处+workflow.ts commitSample 切 `attemptKey(ref, number)`,同批不拆;`recordAttempt` 入参类型收紧为 `AttemptRecord`(唯一调用方本就传该类型,非校验特性);3 新测试+delegation 测试补键断言;判别力自测 4 红其余绿;tsc 干净+327/327(基线 324);授权的断言变更条款未动用;records README/attempt.ts 头注释的过时兼容表述已由主代同步)
  - [x] A13-R1 ✅(2026-11-03 交付并 review 接受:351/351 主代独立复验=基线 349+2;**范围偏离已追认**——任务书只点名 handle.rs,coder rg 排查出第二写点 `stop.rs::record_attempt`(interactive/generation/调查/委派全部 attempt 写入的单点),两处同批切换,理由正确=单改会裂旧 pending+新 succeeded 正是本门禁防的形态;读点 2 处(record_stop_unknown 前缀扫描原样回写、open_work_of 前缀计数)零改动相容并经 reopen→safe_points/rewind-busy 端到端验证;3 处合成夹具键字面量按裁决换新形状,零断言失败;2 新测试(键形态+恢复身份);F11-1 未交付故读侧合同不实现,边界如实登记)
  - [ ] A16 冻结 request 记录写入 purpose(usage._groups 按 purpose 分组而真实 request 无该字段→corrupt;purpose 取值表:interactive-turn/investigation/generation/loop-round/child-<kind>;写面 core/model/request.py+各执行调用点;spec 逐字段确认的 scope 依赖)
  - [ ] A14(三语言;TS 侧 ✅ foldUsage 事件级 invalid-usage:261p;仅约束最终值,临时分量超限合法;两道检查不重复已测;Python/Rust 单点待派)
  - [x] A15-Python ✅(290p;_carry 异常携观测快照+failed_attempt(cause) 同规则折叠;三执行调用点实参延伸;spec:62 口径=observed 含失败 attempt,surface 无需适配;7/7 变异+1 不可达变异如实标注)
    - 口径修正(接受 coder 的 spec 核对):失败**不新增确认但保留事件已确认字段**(spec:38-39 与 TS 一致),非空才写键——我原判"失败不写 finalFields"会丢协议确认,已纠正
  - [ ] A15-P2 两条遗留路径(delegation ask 与 stop-unknown/cancelled 仍丢计量;需各自 owner 释放后接线:F8.5a-1 续派交付后 delegation/message.py;session.record_stop_unknown 需 session 空闲)
  - [x] A15-TS ✅(279p;observed 提升到 runAttempt+terminal WeakMap 键定;8 处实参接线(授权);spec 口径与 Python 同修正;5/5 变异;surface 无需适配)
  - [x] A15-TS2 ✅(**派遣前提被实现纠正**:accept 顺序是两语言共同规则,真分叉在 runTools 无工具面分支(TS 记 failed vs Py/Rust 记 succeeded+turn failed);已修并实测三语言对照;315p;3/3 变异)
  - **三语言不变量(入册)**:attempt 终态=该次调用的协议/结构有效性(core/model 构造表达);业务接受判断(完成合同/toolCalls 可派发性)属 turn 层,不改写 attempt 终态。结构校验失败→failed/invalid-stream;截断/无 toolCalls/无工具面→succeeded attempt+turn failed。后续实现与 review 以此为判据
  - [ ] A15-TS3/P2 同源遗留:recordStopUnknown 派生收尾不带计量(pending 从不带 usage)+ generation/workflow 直接请求取消停 pending 无终态——两语言同族,需 session 释放后各一单点
  - [ ] A15 失败/取消/截断 attempt 保留已观测计量(spec:62;failed_attempt 现无 usage/finalFields;三语言同)
  - [x] A13-P2 裁决:records 层**不建** attempt 校验器(无调用方=死代码,YAGNI);读取边界已足:surface/usage._final 对非 list/非 str/无观测名一律 corrupt-session,5 坏形状测试钉住;写入侧形态由 wire 归一保证。restore 接线待 records 出现 attempt 形状模块时再议
  - [x] A13-TS ✅(251p=220+11+他路20;observe 折叠 usage 事件+Set 确认;succeededAttempt 写 finalFields;7 调用点全覆盖无需改调用方;4/4 变异;一处断言变更=修正固化旧错误行为的测试,认可)
  - [ ] A13-Rust:同(等 Rust 空位:records/ 与 core/model 均被在途占用风险)
- [x] A10-0 根 spec 补句:事实读取归属=同 submission 树(含委派后代)内可读、跨 submission 拒绝(2026-11-10 核实:已入根 tool-conversations spec 归属条款)
- [x] F11 surface 观察(F11-1 投影纯函数 / F11-2 watch+session 公开方法接线)
  - [x] F11-1 Python ✅(surface/{activity,facts,usage}.py 纯函数;240p)
  - [x] F11-1b Python ✅(views.history_page/message_page 共享 _bounds;260p;9/9 变异杀;分页差异登记 L-2)
  - [x] F11-1 TS ✅(surface/{activity,facts,usage}.ts 872 行;220p=194+26;5/5 变异;字段对照表:缺 purpose/owner 与 finalFields→A13/记录层缺口已裁决)
  - [x] 语言层 spec 重建-Python ✅(24R/47S,openspec validate --strict 过;31 旧条款逐条判断表(迁1/改写22/删8/新增2);A2 条款在;config.yaml 精简版已恢复(旧架构描述不回抄))
- [x] F11 surface 观察 — 三语言
- [x] F12 权限完整化 — 三语言
## P0 修复批(Python F1+F2 review 实测复现;TS/Rust F2 同构风险,各自在途特性后接)

- [x] Python P0(GO):✅(38p 含 7 回归;变异验证;owner 入持久 record)①卷锁绑定 close 语义+closed 后 create 拒绝 ②journal 写失败置 faulted 拒后续 append ③尾行缺 \n 先尝试完整解析,成功补 \n 保留(已提交终态不得丢失重跑)④registry key=(channel,sessionId)+principal 归属核对。附回归四条。
- [x] TS P0 ✅(42/42;四项全修;判别力 7/7)
- [x] Rust P0 ✅(53p;3 项修复+1 项所有权免疫;owner 契约实打印比对)
- [x] P1 批(随 F5 前):recover 谎报成功/回放形状校验(KeyError→corrupt-session)/attempt 先登记后发送/internal-error 落盘/close 兜底 finally/cancel 无界等待/预算检查/invalid-limits 码

## Python P0 第二批(F5/F6 review;F7 在途,写入面避开 session/ 与 delegation)

- [x] P0-A 轮内停止优先:迟到模型结果越过已存停止仍派发工具(interactive._after_result)/迟到 end 覆盖 cancelled 调查(workflow.investigation)/迟到 end 留永久悬空 toolCalls 污染后续 wire——三处统一前置 settled 复查+迟到路径走 closure 收尾;补 swallow_cancel 工具侧断言(变异缺口:删守卫 0 红)
- [x] P0-B 授权-执行一致:授权看 rawArguments、执行用 parse 后值(值级策略绕过;对归档实现的回归)→ 授权改用 prepared(python_old 形态)
- [x] P0-C 参数唯一持久(违反 spec 200-520KB 场景):超大 rawArguments 在 assistant 消息/call 记录去重(>64KB 走 artifact 引用,唯一一份);执行后 record-too-large 炸掉为不可接受
- [x] P1 第二批(F8 前)✅(Python,2026-11-03,`tests/test_p1b.py` 19 项回归+17/17 变异杀死;全量 119 passed):read_artifact 单次授权(unknown→blocked 不误译为 failed)+sources 取产生该证据的工具+资源侧只认本 conversation 自有引用/证据读取带 sources/不可前进分片按字符边界对齐或明确报错/save-finish 复查停止期限授权/request 崩溃窗口(attempt 与稳定 key 缓存同批)/workflow 事实读取归属绑定本 submission 树/内联放大补可读 artifactRef/end 补 evidence+interactive end 经 `read_output` 校验/error.message(含委派回执)/workflow 预算 `limits.maxModelCalls`|`maxToolCalls`→failed/model-limit|tool-limit

## TS P0/P1 修复批(review F2-F4;F5 交付后立即派,一个任务合并)

- [x] P0-1 卷锁崩溃回收:改用 typescript_old 已验证形态(node:sqlite BEGIN EXCLUSIVE 锁文件;engines>=24 内置)——O_EXCL 方案违反根 spec"OS 回收进程锁",review 实测 SIGKILL 后锁死 ✅(子进程 SIGKILL 实测回归 `test/p0-regressions.test.ts`;同进程 owners 集合拒绝重复取得)
- [x] P0-2 interactive drive 兜底:对齐 generation(内存兜底+落盘语义,消除 unhandledRejection 进程退出) ✅(turn 驱动壳先落盘再内存兜底,`test/p1-fixes.test.ts` storage-failed 回归)
- [x] P0-3 套件红与文档计数(F5 交付时接管:全绿+README 计数修正+导出面 6 个) ✅(73 项全绿;导出面恰 6 个;storage/session/server/definitions/test/README 与 typescript/README 已同步)
- [x] P1-1~8:stop.requestId+恢复收尾/回放形状校验(含 id-mismatch TypeError)/attempt 先登记(P1-3,含 stop-unknown)/internal-error 落盘/interactive 先 append 后登记 Submission/maxOutputTokens min/maxToolCalls 声明拒绝(fd 泄漏= P1-8 _close_quietly 等价) ✅(`test/p1-fixes.test.ts` 20 项 + 既有套件断言更新;P1-6 min 为既有行为补回归;P1-7 TS 已消费限额,仅补 generation 侧 invalid-limits 拒绝;附带修复 Journal.append 回填 records 对齐 python)
- [ ] L 系列登记:分页形状(消息 items/cursor、turnId、错误码)进 A 批统一;view 状态词汇(running vs accepted);queue-full/maxQueuedInputs;blocked resume;双写窗口(共享 spec 缺口,三语言同)——Python 侧落后:分页 limit 上限、cursor 边界

## Rust P0/P1 修复批 ✅(178p;5 P0+P1+B1/B4 全修;变异 M1/M2 复验红;探针 12/15 转红;剩 workflow tool_facts 授权带 sources 归 A 对齐批)

- [x] R-P0:①授权看 raw→改 prepared(Python P0-B 形态)②调查 commit_candidate 加 status 守卫③停止窗口 batch:per-call 执行前 settled 复查+open_running 幂等守卫(已非 running 不写)+stranded closures 补救+end 终态不丢弃④child commit_completed 加 working 守卫⑤参数唯一持久(64KB ref 化+派发前 1MiB 预检,对齐 Python P0-C)
- [x] R-P1 八项:read_artifact sources/归属绑定/字符边界分片/save-finish 复查/request 同批/内联放大 artifactRef/end evidence/error.message;B1 workflow limits;B4 attempt 先登记;B2/B3 登记(ToolContext 字段/replay 消费,归 F12)
- [ ] 变异存活补负控:M1 publish_terminal 守卫/M2 commit 守卫(迟到结果路径测试)
- [x] Python 第三轮 ✅(141p;8 变异全杀;补抓 conversation_create 冷重放 corrupt 洞):授权窗口内 per-call settled 复查(_after_result 进 batch 前不解授权窗口;execute 前复查)+child complete working 守卫+调查授权窗口同族——等 TS review 结果合并派
- [x] 附带:Rust README 执行链顺序描述同步(P0-1 修复时)

## TS P0/P1 第二批(F5-F7 review;P0-1 裁决:保持单批原子,提前退出路径先提交已产生 changes 再 settle)

- [x] TS-P0-1:batch.ts runOne/endBatch 的 null(blocked)与提前退出分支先 chain.commit(draft.changes) 再 settle——批内已执行调用的 call 记录/回执/assistant 消息不得丢失;修正 test/tools.test.ts:219 反向固化断言;补变异负控(M3 停止约束判别测试)
- [x] TS-P1-6 ✅(workflow 事实读取归属绑定 ownTurn+sources;3 项新测试+反例证明;核验通过)
- [x] TS-P1 其余五项:①授权传 prepared(非 raw 字符串)②parse 产物二次 schema 校验③参数唯一持久(>64KB 引用化;200/490/520KB 三场景必须完成——spec 明文)④parse 放大上限(派发前 tool-arguments-too-large 拒绝)⑤read_artifact 归属绑定+sources⑥workflow 事实读取归属绑定+sources+有界
- [x] TS 落后项:end 补 evidence/interactive readOutput/内联放大 artifactRef/request 同批/save-finish 期限复查/workflow limits(maxModelCalls/maxToolCalls)/investigation maxToolCalls/read_artifact schema 与实现对齐/不可前进分片
- [x] TS M3 负控:stopSignal 永不 resolve 应有测试判别(工具执行受停止约束)

## Rust 补:委派创建路径停止复查(Python 第三轮交接发现)

- [x] Rust delegation::run_tool / child::create 缺 input_settled 复查(其 drive 循环有,创建路径无):停止后 conversation_create 仍派发→留 working child+驱动任务→冷重放 adopt_children 失败→corrupt-session 永久不可重开。Python 已在 tool/batch.rs owner 侧修(delegation 路由复查),Rust 同族待补(rust/src/core/conversation/delegation/tools.rs 或 batch.rs 派发前)。
- [x] 探针技巧传递:authorize 同步回调无法阻塞→用"park 且吞取消的 host execute"等价构造停止窗口(Python 第三轮实证;TS/Rust review 复用)。

## TS 细粒度债务队列(每项一个 subagent;review F5-F7 拆出)

- [x] TS-2 workflow 事实读取归属+sources(context.ts ownTurn;3 测试+反例证明;核验通过)
- [x] TS-8 end 补 evidence(**核验发现已由被终止的大任务落地**:batch.ts completeEnd 调 storeEvidence,超限 artifact;end.ts 无需改;3 测试+负向对照)
- [x] TS-6 分片字符边界(已实现:evidence.ts 双向 0xc0/0x80 回退)
- [x] TS-9 内联放大补 artifactRef(已实现:projection.ts materialize)
- [x] TS-10 request attempt 与缓存同批(已实现:port.commitSample)
- [x] TS-12 workflow limits(已实现:INVESTIGATION_LIMITS + round.ts model-limit)
- [x] TS-13 interactive readOutput(已实现:INPUT_KEYS 含 readOutput)
- [x] TS-1 ✅(核验:授权传 prepared 对象 284/481 行、parse 二次 schema、oversizedPrepared 派发前拒;本次补派发前 settled 复查+负向对照;**TS 全量收敛 154/154**)
- [x] TS-11 save/finish 复查(**核验:admissible() 三项已就位,与 Python _admissible/Rust admissible 三语言同形**;本任务贡献=6 项回归+负向对照 1pass/5fail+文档;context.ts 字节未改)
- [x] TS-3 参数 >64KB 引用化核验(argumentsRef 已在 arguments.ts;需核验+补 200/490/520KB 三场景测试)
- [x] TS-5 ✅(核验:scopeOf 返回 null→dispatch 不发授权,归属核对确在授权前;3 新测试;TS 全量 183/183)
- [x] F9-1 TS 记录层 ✅(records/timeline.ts 348 行;26 项含 A4 反例;22 守卫变异全杀;183/183;seqs 集合判据注释明确优于 Python 版)
- [ ] **裁决 A12(授权问询顺序,三语言不一致)**:read_artifact 不可寻址 ref 时——TS 与 TS-2/workflow 事实读取一致(先归属→不发授权问询→artifact-not-found);Python/Rust 的 read_artifact 是先授权→资源侧拒绝(多一次宿主问询)。**注意 Python 自身两条路径就不一致**(_owned_call 先归属,read_artifact 先授权)。裁决:TS 顺序更优(不给宿主探测存在性的机会),**F12 权限批统一 Python/Rust 向 TS 对齐**;因属宿主可见面(授权问询次数),统一时在 session-service 或 tool-conversations 补一句"不可寻址引用不发起授权问询"。当前三语言各自自洽、测试全绿,不阻塞功能。
- [x] ~~TS-14 深度防御~~ **砍掉(2026-11-03 用户指令:禁止自我幻想的攻击面)**:spec 的伪造场景全指模型伪造调用;session-service:224 卷单进程独占 + 01-system"进程内模块属可信部署代码"——写入自己 journal 需先持有卷锁=已在信任边界内。TS-2 的读取面归属校验(spec tool-conversations:42 明文)已足够。
- [x] A11 TS ownTurn 依赖"workflow 调查不写 turn: 记录"的偏离;三语言 turn 归属表达统一(对齐批)

> 盘点结论(2026-11-03):被终止的"TS P0/P1 第二批"大任务在 kill 前已落地 TS-3/6/8/9/10/12/13 七项(batch.ts 574 行、arguments.ts argumentsRef、projection.ts materialize、workflowChannel INVESTIGATION_LIMITS、interactiveChannel readOutput)。**教训**:大任务虽违规,但其已落地产出可用;终止后必须盘点真实状态再派发,否则会重复劳动。本次盘点用精确 grep(函数名/常量名)而非粗粒度词。

## 冻结清单(1.0 后打磨,2026-11-03 用户二次纠偏;不派不发)

- A8 残留:点段/重复斜杠组合分叉、host 位 <>^| 与 U+00A8 等分叉、NaN 序列化(TS/Rust 静默 null vs Python 拒;冻结 payload 不可达,宿主 toModel 面真可达但非阻塞)
- A17 摘要章节识别三语言口径(Rust 整行更严;保守方向,不阻塞)
- L 剩余:队列满语义、blocked resume、双写窗口
- A11 turn 归属表达统一(TS ownTurn 依赖调查不写 turn 记录;A10-1 交付后复核)
- Rust read_artifact sources(A10-2):workflow/child 面恒空——**复核**:是否阻塞 F11 facts?若阻塞则解冻

## 跨语言对齐债务(review 裁决,随 F12 或专门对齐批处理)

- [ ] A18 rewind 面轻微差(F9-2b/TS F9-2 review,2026-11-03):Rust `operationId` 只拒空(`invalid-input`)vs Py/TS 正则(`invalid-request-id`);Rust 回执不持久化 `expectedHead`(replay 以 `from` 整对等价比较——首次成功时两者恒等,语义等价)。公开错误码差一处+内部记录形状差一处,低影响不阻塞,对齐批统一

- [x] A1 ✅(TS redirect:'manual',3xx→invalid-request 不可重试,与 Py/Rust 逐条一致;6 新测试+判别力;194/194;其余分类核对:仅两处不可达分叉报告未修(NaN 序列化、baseUrl 裸 TypeError 逃出)→并入 A8)
- [x] A2(时间戳声明)→ **依赖语言层 spec 重建**:重写中三语言 openspec/ 被整体删除(git D 状态)尚未重建,A2 那句话随重建写入(见下条)
- [ ] A3(观察) lone surrogate:TS 落盘 \\uDXXX 转义 vs Python invalid-json;A4 clone NaN 静默 null;A5 protocol 流健壮性 4 处(delta 原始类型/null 元素/错误体首 chunk/空 blocks)——F4+ 消费者出现时对齐
- [ ] A7(Rust review) 宿主回调 panic 的跨语言差:code 一律 internal-error(Python 为 invalid-output/invalid-credential)且 panic 终态持久化(Python 仅内存)——裁决方向:panic 落盘与否三语言对齐,F12 批
- [ ] A8(Rust review) 装配校验差:浮点限额(Rust 接受 8192.0/Python 拒)、baseUrl 校验器(urlsplit vs url::Url)、wire 浮点 index——并入 A5 同批对齐
- [x] A10-Rust ✅(273 绿;先归属后授权;declared_sources 按全部可派发工具面;4 变异全杀;interactive 侧无同缺口已核实)
- [ ] A10-3 Python **已验证待解禁**(重派实例在 session.py 占用处正确停手;diff 9 行+3 测试已在 /tmp 红→绿验证 263p;F8.5a-1 交付后三步应用,无新决策)
  - 裁决(sources 解析口径,纠正任务书错误):三语言为**首个匹配**(channel 工具→命名配置→委派目标),**非并集**;`conversation_sources`(artifact 读取面)的并集是另一套约定,勿混。后续实现者照此,不得加并集。
  - 文档落点:session/README.md:11(已超前声明"含委派配置工具",落地后措辞压实);core/tool/README 不动。
  - 复现证据:修复前父级 read 授权 `sources: []`,修复后 `["private"]`。
- [x] A10-2 Rust:read_artifact 在 workflow/loop 调查与 child 对话 sources 恒 [](conversation_sources 遍历 session.tools() 而流程面为空)→ 改用 declared_sources 并集(core/tool/batch.rs;排队)
- [x] A10-1 TS:ownTurn 拒委派 child 的 call(裁决:同 submission 树内可读)→ F12/对齐批改 context.ts ownTurn 扩展 investigations+delegation 树
- [x] A10-0 根 spec 补一句:事实读取归属=同 submission 树(含其委派后代)内可读、跨 submission 拒绝(tool-conversations 或 session-service)
- [x] A9(Rust review) estimate_input_tokens dead_code reason 过时(F2 落地仍无调用方)——F10 接线或移除
- [ ] A6(观察) 测试缺口对称补:readOutput 第二参、prompts 资产缺失、execute 拒绝路径终态断言、TS replacer 直测

## 语言层合同重建(2026-11-03 发现:重写删除了三语言 openspec/,AGENTS.md 要求每语言定义实现约束)

- [x] 三语言 openspec/ 重建:python/typescript/rust 各建 openspec/specs/native-runtime/spec.md,从**旧树(git show HEAD:python/openspec/specs/native-runtime/spec.md 等)**迁移仍然成立的实现约束条款,按新树结构改写;删除已过时条款(如 HTTP 交付、旧 core.py 路径);写入 A2 时间戳 Requirement。迁移逐条判断"仍成立/已过时/需改写",不留僵尸条款。
- [ ] 三语言 openspec/changes/ 目录重建(空,供后续语言级 change)

- [ ] 收尾:根 README 版本表/实现矩阵更新;`*_old` 处置(保留参考或删除,届时定);分发包外消费验证;归档

## 2026-11-14 复核：剩余 10 个未勾选项的当前状态

以下为**当前代码**的复核结论，不改写上方原始记录。判定：已关闭 3、仍开放（宿主可见）5、仍开放（内部/低影响）2、不适用/已过时 1。

| # | 项 | 判定 | 证据 |
| --- | --- | --- | --- |
| 1 | L 系列（分页形状 / view 词汇 / queue-full / blocked resume / 双写窗口） | **已关闭** | 三语 `messages()` 都是 `{messages, nextCursor}`、limit 1..200、越界 `invalid-input`、游标不符 `invalid-cursor`；`view` 的 running/blocked/accepted 与 `timeline-branches` 一致；`maxQueuedInputs`/`queue-full` 429 三语都有；blocked resume 三语都有。仅剩**内部**差异：Py/Rust 投递态落 `accepted`、TS 落 `included`，公开 InputView 都收成 `delivery: included`。 |
| 2 | M1/M2 变异负控 | **仍开放（内部）** | 守卫都在（`handle.rs:1215`、`investigation.rs:749-759`、`child.rs:816-818`），Python 有直接负控；但 Rust 缺少「删掉守卫就变红」的判别性用例。 |
| 3 | A3 孤立 surrogate | **仍开放（宿主可见）** | 流帧路径已三语对齐；**日志路径仍分叉**：Python `invalid-json`（`journal.py:190-197`），TS 落成 `\uDXXX` 转义（`journal.ts:369-374`）。Rust 天然安全。 |
| 4 | A4 clone NaN → null | **仍开放（宿主可见）** | TS `clone` 是 `JSON.parse(JSON.stringify())`（`util/json.ts:5-6`）、证据序列化无 replacer（`evidence.ts:29-38`）；工具返回 `{n:NaN}` 时 TS 持久化为 `{"n":null}` 且**调用成功**，Python 是 `invalid-tool-result`。 |
| 5 | A5 protocol 流健壮性 4 处 | **仍开放（宿主可见）** | 3 处已对齐（null 元素、错误体首 chunk、空 blocks）；仍分叉的是 **delta 原始类型**：Python 非 dict 即 `invalid-stream`（`chat_completions.py:565-567`），TS/Rust 把字符串/数字 delta 当成「没有增量」并完成。 |
| 6 | A7 宿主回调 panic | **仍开放（宿主可见）** | 「Python 只留内存」已过时——两语都会落盘。真正的差异是**码**：Python 凭证异常 `invalid-credential`、end 校验 `invalid-output`、工具 `tool-failed`；Rust 驱动内 panic 一律 `internal-error`（`driver.rs:43-46`）。TS 与 Python 同侧。 |
| 7 | A8 装配校验差 | **仍开放（宿主可见）** | 浮点限额：Python 要求 `int`、拒 `8192.0`；TS `Number.isSafeInteger(8192.0)` 为真、Rust `safe_integer` 接受。零宽字符：只有 Rust 拒（`provider.rs:153-159` 的 U+200B–U+200E/U+FEFF），Py/TS 接受。baseUrl 的 C0/反斜杠/DEL–C1/NBSP/坏百分号转义三语都拒。 |
| 8 | A10-3 Python「待解禁」diff | **已关闭** | 那份 `/tmp` diff 不在树里，但对应行为已落在三语活查找里且是**首个匹配、不是并集**（`session.py:792-814`、`session.ts:754-761`、`handle.rs:1344-1359`）。只在委派面上的工具不再被读成 `[]`。 |
| 9 | A6 测试缺口对称补 | **仍开放（内部）** | 四项都还在：`read_output` 第二参被断言丢弃、无「prompts 资产缺失则失败」用例、execute 拒绝路径缺三语对称终态断言、TS journal replacer 无非有限数的直测。 |
| 10a | 三语 `openspec/changes/` 目录重建 | **已关闭** | `python/openspec/changes/journal-read-index/`、`typescript/openspec/changes/{journal-read-index,loop-input-birth-index}/`、`rust/openspec/changes/` 均已存在。 |
| 10b | 收尾（README 版本表 / 矩阵 / `*_old` / 分发消费 / 归档） | **不适用（除 `*_old`）** | 本 change 已归档；根 `README.md` 有 0.1.0 版本表与 schema 映射；矩阵已标注 2026-11-10 快照过时并记录多次源码外消费。唯一无裁决的是 `archive/{python,typescript,rust}_old/` 的去留——登记原文即「保留或删除，届时定」，不是行为缺陷。 |

**修复顺序（按数据完整性优先）**：A4（TS 静默把 NaN 写成 null——持久事实被篡改，非拒绝码差异）→ A3（同一 JSON 边界，可与 A4 并列）→ A8（装配期拒绝，不改已写下的事实）。M1/M2 与 A6 只缺判别性测试，不先开修复批。

### 2026-11-14 修复进度

| 项 | 状态 | 提交 | 关键证据 |
| --- | --- | --- | --- |
| A4 TS `NaN`→`null` | **已修** | `e5cf2ba` | 证据序列化与模型投影在非有限数上抛 `invalid-tool-result` / `invalid-tool-projection`。**大证据（>8KB）路径原先调用成功且 artifact 正文是 `{"n":null}`**——宿主从未返回过的值被持久化；现两路都拒。 |
| A3 孤立 surrogate | **已修** | `5639305` | `append` 的 replacer 检测未配对代理并抛 `invalid-json`/400，写在 `encodeResponses`/`writeAll` 之前，拒绝时字节与 `seq` 均不变。合法代理对（`😀`、`\uD800\uDC00`、`\uDBFF\uDFFF`）、BMP 极值、emoji 键均正常往返。 |
| A4 残留：workflow `qualify` 先 `clone` | **已修** | `4a9b5a0` | `complete`/`completeEnd` 改用 `jsonCopy`（非有限数抛 `invalid-tool-result`，其它 stringify 失败仍落原码），`toJSON` 仍只跑一次、资格检查仍在物化之后。`end` 有同一结构性洞，一并收口。通用 `clone` 刻意未改。 |
| 夹具连带缺陷 | **已修** | `5639305` | `history-response-metadata.test.ts` 与 `summary-material.test.ts` 用 `text.slice(0,2)` 把 🙂 切成孤立高位代理——夹具在写非法输入，改按码点切（`Array.from`），**未放宽守卫**。 |
| A8a Rust 配置接受浮点 | **在办** | — | 合同 `session-configuration:40` 明文「不接受布尔、浮点或不安全整数」；Rust `safe_integer` 接受 `8192.0`。TS 因 `JSON.parse` 无法区分整数与浮点，此项在 TS 不可强制。 |

四套门禁（`4a9b5a0`）：Python **1632**、TypeScript **2512**、Rust **1430**、`--features mcp` **1442**，全 0 failed。

### 2026-11-14 独立评审（grok，sol 配额暂缓）：本阶段**未通过**

探针在 `0a480a5` 上是红的，所以有判别力。已堵住的部分：工具 `execute` 返回的**原始** `NaN`/`±Infinity`（内联、artifact、`toModel` 投影、workflow `qualify`）现在是 `invalid-tool-result` / `invalid-tool-projection`，不再有 artifact 被写成 `{"n":null}`。journal 的孤立 surrogate 检测也不误判合法代理对（9 组合法对、`U+10000`、`U+10FFFF`、emoji 键全部通过），拒绝时文件字节与 `seq` 不变。

**但仍有 5 条同类路径会让宿主值被静默改写或绕过校验**：

| # | 路径 | 实测 |
| --- | --- | --- |
| 1 | `prepare` 末尾 `clone`（`core/tool/arguments.ts`） | schema 未声明 `number`/`integer` 时，宿主 `parse()` 交回 `{n:NaN}` → `prepare` 结果已是 `{"n":null}`，调用 **succeeded**，evidence `{saw:{n:null}}` |
| 2 | workflow 宿主状态（`ctx.save` / `ctx.finish` / `initial`） | `{n:NaN}`、`new Number(NaN)` 都 **completed**，journal 里 `"n":null`，`finish` 的对外 output 就是 `{n:null}` |
| 3 | journal replacer 只查 `typeof === 'number'` | `new Number(NaN)`、`toJSON()` 返回装箱数都落成 `null` 且 append 成功；metadata `{n:new Number(NaN)}` 建会话并持久化 `null`（原始 `NaN` 反而会被拒） |
| 4 | `serialize` 不扫 surrogate | 内联 `'\uD800'` 一路到终态批才被 journal 拒（轮次 `invalid-json`、call 停 `running`，与旧「小证据 NaN」同形） |
| 5 | 装箱 `String('\uD800')` | 调用 **succeeded**，evidence `"\ud800"`；超 8KB 时 artifact 正文同样含它，而 Python 在写 artifact 前就失败 |

**根因**：判据散落且只看裸类型；`clone`（JSON 往返）仍在物化宿主值。评审确认**不该改 `clone` 本身**——它的语义就是 JSON 往返，缺口在仍用它物化宿主值的调用方。

**侧面记录（非阻断）**：`-0` 三语拼写不同（TS 落 `0`、Python/Rust 落 `-0.0`），是本轮之前就有的差异，既有测试断言解析后为 `0`。

**处置**：按根因分三条独立任务收口——① 抽出唯一「可持久化」判据并补齐 journal 与 `serialize` 两处守卫（含装箱数与装箱字符串）；② `prepare` 物化消费该判据；③ workflow `initial`/`save`/`finish` 消费该判据。**在三条全部落地并复验前，本阶段不得宣称完成。**

### 2026-11-14 评审阻断的收口进度

| 阻断 | 状态 | 提交 | 对齐依据与关键证据 |
| --- | --- | --- | --- |
| ①`prepare` 末尾 `clone` | **已修** | `d26ea94` + `016da58` | Python 实测：未约束字段上的 `NaN` 在 `clone`（`allow_nan=False`）失败、被收成 `_reject("$","schema")` → `invalid-arguments`/400，details `{constraint:"arguments",field:"$",expected:"schema"}`。TS 同码同 details。`toJSON` 残留一并收口：`prepare` 的那一次物化改走 `persistableReplacer`，10 组输入与 `clone` **逐字节相同**，合法 `toJSON` 只调用 1 次。 |
| ②workflow `save`/`finish` | **已修** | `b6b78be` | Python 实测：`save({n:NaN})` → `failed`/`internal-error`（`clone` 的 `ValueError` 非 `ServiceError`，`session.py:893`）；`finish({n:NaN})` 与 `readOutput` 返回 `NaN` → `failed`/`invalid-json`（`context.py:159-162` 捕获 `TypeError`/`ValueError`）。TS 分别对齐这两个码，`output` 不再是 `{n:null}`。 |
| ②`initial` | **在办** | — | Python 在 `submit` 就拒：`invalid-input`/400，**零记录**（`session/workflow.py:33-47`）。TS 的 `parseInitial`（`session/workflow.ts:56-63`）仍用 `clone`，实测 `initial: () => ({n:NaN})` → completed、`state:{"n":null}`。 |
| ③journal 装箱数漏检 + `serialize` 不扫 surrogate | **已修** | `214c433` | 判据收成 `util/json.ts` 的 `canPersist` / `persistableReplacer`：非有限数（含装箱 `Number`）、孤立 surrogate（含装箱 `String` 与对象键）、`bigint` 一律拒；`undefined`/函数/symbol **不拒**（JSON 会丢弃，拒绝会让今天能落盘的值开始失败）。`clone` 未改。 |

四套门禁在 `b6b78be` 之后仍需复跑；`214c433` 时 TS 为 **2517 passed**，`d26ea94` **2521**，`016da58` **2529**，`b6b78be` **2529**。

**另一条已裁决的分歧（A8a）**：合同 `session-configuration:40` 要求整数字段「不接受布尔、浮点或不安全整数」，而 `usage-statistics` 合同明文「JSON 的 `1`、`1.0`、`1e0` 是同一个整数」。因此 Rust 只在**声明期**收紧（新增 `config_integer`，只认 `as_u64`），`safe_integer` 的浮点回退**保留**给 usage 回包。`3ed6ee6`，两套 1433 / 1445。TypeScript 因 `JSON.parse` 无法区分整数与浮点，此项在 TS **不可强制**。

**四套门禁（`cb75bc1`）**：Python **1632 passed / 1795 subtests**、TypeScript **2533 passed**、Rust **122 目标 / 1433 passed**、`--features mcp` **1445 passed**，全部 0 failed。

### 2026-11-14 复验（grok，`cb75bc1`）：5 条旧阻断全部收口，但发现 1 个新阻断

**已确认收口**（逐条探针，且探针在 `4a9b5a0` 上是红的）：

| 条 | 复验结果 |
| --- | --- |
| 1 `prepare` 原始结果 | `ArgumentError`，`details {constraint:'arguments',field:'$',expected:'schema'}`；`execute` 0 次；call `failed`/`invalid-arguments`；journal 无 `"n":null`、无 `\udXXX` |
| 2 `prepare` 的 `toJSON` | `toJSON` 只进 1 次，同一 `ArgumentError`，无改写 |
| 3 `save` / `finish` | 非有限数 `internal-error`、surrogate `invalid-json`、`finish` 全 `invalid-json`；`revision` 仍 0、`saved` 仍 `{}`；合法值仍完成（`-0` 落 `0`） |
| 4 workflow `parseInitial` | `invalid-input`/400，journal 字节与 `seq` 不变，无 `input:`/`workflow` 记录 |
| 5 loop `parseInitial` | 同上，且 `advance` 为 0 |

**判据本身通过**：`-0`/`1.5`/`MAX_SAFE_INTEGER`/`null`/`false`/合法代理对/emoji 键/装箱有限数均与 `JSON.stringify` 逐字节相同；共享引用通过；环是拒绝而非栈溢出；`canPersist` 测到 **8192 层**、replacer **5611 层**才抛；装箱 `Boolean(false)` 落 `false`；`undefined`/函数/`Symbol` 的省略与 `JSON.stringify` 一致；`toJSON` 各调用一次。**原子性**：`prepare` 不派发；`save`/`finish` 不推进 revision、不写 completed output；`parseInitial` 连失败记录都不写。

**错误码判定**：四个码按入口分开，与既有合同一致，不是同一入口上的冲突——`prepare`→`invalid-arguments`、`save` 非有限数→`internal-error`、`save` surrogate→`invalid-json`、`finish`/`readOutput`/环→`invalid-json`、`parseInitial`→`invalid-input`、`serialize`→`invalid-tool-result`、`jsonCopy` 的 `bigint`→`invalid-evidence`、journal→`invalid-json`。

**新阻断（唯一）**：`ctx.request(key, configuration, material)` 的 `material` 原样进 user content，再由冻结请求用 `clone` 物化（`core/execution/workflow/request.ts:120`，content 组装在 `core/context/messages.ts:35`）。`{n:NaN}`、`{n:+Infinity}`、`new Number(NaN)` 都让 workflow **completed** 且冻结请求的 user content 是 `{"n":null}`。对照 `ctx.investigate`：它不走这个 `clone`，`NaN` 在 journal 被拒、输入 `failed`/`invalid-json`，**无 `null` 替身**——两条路径不一致。

**同类缺口（非「写成替身且成功」）**：`toModel` 返回 `'\uD800'` 时证据合法、`running` 已落盘（`core/tool/batch.ts:765-768`），但终态批到 journal 才被拒 → turn `failed`/`invalid-json` 而 **call 永久停在 `running`**。这违反「未配对调用必须闭合」；`execute` 返回值非法时会先失败，只有 `toModel` 漏了这一步。

**查过且无替身成功的路径**（不算缺口）：session `metadata`（`invalid-json`，0 字节，session 未注册）、generation `readOutput`（`failed`/`invalid-json`，`output` 未写）、interactive `end` 的 `readOutput`（call `failed`/`invalid-tool-result`，无 `{n:null}`）。

**处置**：两条各派一任务（`ctx.request` 的 material；`toModel` 的非法内容）。**在两条落地并复验前，本阶段仍不得宣称完成。**

### 2026-11-14 复验后两条的收口

| 项 | 状态 | 提交 | 证据 |
| --- | --- | --- | --- |
| `ctx.request` 的 material | **已修** | `181b76a` | 评审给的 `request.ts:120` 是近似位置；真正物化在 **`core/model/request.ts:120`** 的 `messages: clone(messages)`。`material` 虽声明为 `string`，但 TS 类型在运行时被擦除，`requestOnce`/`sampleDirect` 都不检查 `typeof`，宿主传对象确实可达。选 `invalid-json`（与 `ctx.investigate` 的同类拒绝一致）。实测 `{n:NaN}`／`{n:+Infinity}`／`new Number(NaN)`／`{a:{b:[1,Infinity]}}`／`{toJSON:()=>NaN}` 均 `failed`/`invalid-json`、**模型未调用**、journal 无 `"n":null`。校验顺序未变（句柄→`validKey`→configuration→缓存命中→`execute`→material）。 |
| `toModel` 返回非法内容 | **已修** | `a9d9ad3` | `projection.ts` 的 `baseText` 对字符串返回值用 `canPersist`，不通过抛 `invalid-tool-result`。**改前**：`wait()` 为 `failed`/`invalid-json`、call 只有 `running`、0 条回执；**改后**：call `failed`/`invalid-tool-result`、回执与 `callRef` 配对、turn `completed`。落在 8KiB 截断之外的尾部 surrogate 同样失败，不会被截掉后当成功。 |
| 失败回执自身带非法内容 | **在办** | — | `toModel` 抛 `Error('\uD800')` 或抛带 `{text:'\uD800'}` details 的 `ServiceError` 时，失败回执的 `message`/`details` 自身非法 → 终态批仍被 journal 拒 → call 停在 `running`。处置方向：失败回执在进终态批前自检，非法则**降级为只带 code 的安全形态**，优先保证「call 一定有终态」。 |

`181b76a` 时 TS **2542 passed / 0 failed**。

### 2026-11-14 三轮终审（grok，`382cb68`）：仍不能签，定位到一条结构性阻断

**上轮两条已收口**（探针能区分 `cb75bc1` 与 `HEAD`）：`ctx.request` 的 material 对 `NaN`/`+Infinity`/装箱/`bigint`/孤立代理/`toJSON→NaN` 全部 `failed`/`invalid-json`、模型 0 次、无 `request:` 记录；`toModel` 返回孤立代理 → call `failed`/`invalid-tool-result`、回执配对、turn `completed`。`seq` 连续、文件以换行结尾。

**唯一阻断：串行 `driveBatch` 的收口可以失败到丢失终态。**

`markDispatch` 在 `execute` **之前**单独提交 `running`；失败回执在之后的 `flush` 才写。若该次 `flush` 被 journal 拒（`invalid-json` 或 `record-too-large`，**journal 并不 faulted**），轮次以该码收尾而 **call 仍是 `running`**、无回执；`recover()` 只结未收尾的 turn，返回 `false`，**不补**。并行路径有 `closeFailedParallel` 兜底，串行没有。

实测触发组合（串行）：`execute`/`toModel` 抛 `ServiceError('\uD800')`（带不带 details、`replay:'safe'` 同样）→ call `running`、同批第二个 call 也 `running`；`Error` 的 `message` 为 `{toJSON(){return NaN}}` → 同上；message/details 约 **1.2MB** → `record-too-large`；抛出的值 `toString()` 再抛 → `internal-error`。卡住那次是 7 行：seq 6 同批写 assistant 声明与 `call:running`，seq 7 只把 turn 写 `failed`。

**`382cb68` 为何没盖住**：它只净化 `message`/`details`，**没检查 `code`**，也没有「收口失败再写一条最小回执」的第二个动作。

**同一根因的另外三处（`directMaterial`，非阻断但需定级）**：`new Map`/`new Set` 的 `canPersist` 为真、`clone` 写成 `{}`；`Date` 写成 ISO 字符串；`toJSON` 返回 `undefined`/函数时 `directMaterial` 返回 `undefined`，冻结后的 user 消息直接没有 `content`——这三种都仍在「模型被调用、input `completed`」的前提下发生，属标准 JSON 语义而非发明值，但 `{}`/缺字段确实是宿主内容丢失。

**跨语核实**：**Rust 结构上安全**（`String` 必为合法 UTF-8，`serde_json::Value` 装不进孤立 surrogate 或非有限数）。**Python 有同一处洞**且更窄：`_fail` 的收口批若因宿主 `ServiceError` 的 `code`/`details` 含孤立 surrogate 或 `NaN` 被 journal 拒（`allow_nan=False`），call 同样停在 `running`、`recover()` 不补（`core/tool/batch.py:121-132`）。

**处置**：TS 与 Python 各派一条（串行收口的不可失败化）；`directMaterial` 的三处标准 JSON 语义改写另行定级。

### 2026-11-14 配对不变量的收口（R3 阻断及其旁证）

| 项 | 状态 | 提交 | 证据 |
| --- | --- | --- | --- |
| 串行收口可失败丢终态（TS） | **已修** | `2420191` | `code` 也过 `canPersist`（非法→`internal-error`）；`messageOf` 包住 `String`/`toString`；收口走 `commitDraft` 并逐层降级（整批只留 `{code}` → 换安全码 → 按调用拆单条）。四类载荷（`ServiceError('\uD800')`、1.2MB message/details、`toString()` 抛出、同批第二个 call）均得到失败终态并配对；`recover()` 返回 `false` 是「已配对」而非「无事可做」。 |
| 同上（Python） | **已修** | `511c7e2` | 同类降级。并纠正一个前提：surrogate 情形原本**不会**停在 `running`（外层失败路径把它改写成 `failed`/`invalid-json`，只是丢了原诊断）。 |
| 基记录贴近 1 MiB 时无法配对 | **已修** | `6f5b408`（Py）/ `8009419`（TS） | 新增**提交前预检**：估算 `recover()` 那批（比 `{code}` 降级更大），放不下就不写 `running`、不进入 `execute`，call 收成 `not-executed`/`record-too-large`。记录超限不再合成 `storage-failed`（只有 write/fsync 失败才走 faulted）。边界——Python：`sources` 1,046,135 派发（恢复行正好 1,048,576）、1,046,136 被拒；TS：1,046,199 执行（`running` 行余量 841）、1,046,200 被拒；几十 KB 不受影响。 |
| `material` 的三种标准 JSON 改写 | **已修** | `5cf46cf` | 公开签名本就是 `material?: string`，现在运行时执行它：非字符串 → `invalid-input`/400、模型 0 次、零写入。顺带发现 `ctx.investigate` 原先会**先写下垃圾开口消息**（`{}` / ISO 字符串 / 无 `content`）再以 `corrupt-session` 失败——现在在写入前就拒。合法字符串（`''`、emoji、合法代理对、100KB）逐字节不变。 |

**实现方自报的已知边界**（尚未覆盖，需判定可达性）：workflow 恢复批里的 checkpoint 记录未计入预检；`delegation !== null` 走 `stageOpenClosures` 子树收尾时估算偏小；`carryExplicitLayer` 整层抄写 >64 字节余量；本次之前已落盘的旧 `running` 不会被重写；`cancel`/`interrupt_and_send` 可能把 stop 与新接纳并入收口批。

### 2026-11-14 四轮终审与预检的正确化

**四轮判定**：R3 那四类串行收口已关上（探针有判别力），但预检**低估了两类公开恢复批**，`running` 仍会被留下：

| 阻断 | 形状 | 实测 |
| --- | --- | --- |
| ① workflow 恢复批的 checkpoint 未计入 | state 400,000 + sources 700,000 | `running` 行 701,202；`recover()` 两次 `record-too-large`；call 仍 `running`（state 20,000 + sources 1,000,000 则成功） |
| ② `delegation !== null` 的 child 子树收口未计入 | child material 8,000、sources 1,040,000 | 最大行 1,041,849；`recover()` 两次超限；echo 仍 `running`（sources 1,030,000 则成功） |
| ③ 降级阶梯顺序错（诊断保真度） | 串行两 call、sources 524,000 | 合批超 1 MiB → **先改成 `internal-error` 再拆**；拆开后单行只有 525,850，**本可保留 `tool-error` 与原 message**。Python 按 call 提交，不先改码 |

**① ② 的修法（`0d580bb`）**：不再用近似公式，改为**量真实恢复批**——`runningBudget` 把 `running` 标记交给会话，在一份记录副本上调用与 `recover()` **同一套** closure 构造器组批，再用 `JSON.stringify` 量那一行；放不下就 `not-executed`/`record-too-large`，不进入 `execute`。为此 `WorkflowPort`/`DelegationPort` 增加只读的 `recoveryBytes(pending)`，预检用固定宽度的 `PREVIEW_STAMP` 而不调用时钟。边界：workflow state 20,000 + sources 1,000,000 仍执行、state 400,000 + sources 700,000 被拒；interactive + working child 的 sources 1,030,000 仍执行、1,040,000 被拒。**性质**：任何走这些构造器的新增收口记录都会自动计入，不再依赖手写公式。

**代价（须记录）**：每次派发现在同步 stringify 一次恢复批（workflow 含整份 checkpoint）。有界，但大 checkpoint 下是可见的常数开销。

**③ 在办**：阶梯改为「先拆批保留原码 → 单条仍拒才 `{code}` → 再拒才换安全码」。

**TS 门禁**：`0d580bb` 自报 **2561 passed / 0 failed**。此前出现过一次 `host own await ends finitely on deadline`（约 3294ms 撞 3s 看门狗）——**隔离跑该文件 33/33 连过 3 次**，确认是并发跑多份 `npm test` 时的调度饥饿，不是代码回归；已把该文件的看门狗从 3s 提到 15s（`c613e95`，注释写明「只防挂死、不是产品时延」，产品终态断言未动）。

### 2026-11-14 sol 恢复后的独立复核（双评审重新成立）

grok 已审到 `b6e5eb1`；sol 恢复后分两路独立复核。**sol 找到了 grok 与我方都漏掉的东西**，这正是双评审的价值。

**sol 的阻断 1（判据可绕过）**：`canPersist` 用 `instanceof Number`/`instanceof String` 识别装箱值，可被绕过——
- `vm.runInNewContext('new Number(NaN)')` → 调用 **succeeded**、evidence `{n:null}`；
- 跨 realm `new String('\ud800')` → **succeeded**，journal 存了孤立 surrogate；
- 本 realm `new Number(1)` 加 `Symbol.toPrimitive: () => NaN` → `execute` 与 `parse` 均 **succeeded**/`null`。

**sol 的阻断 2（预检自身会抛）**：串行两 call，第二次 `recoveryBytes` 抛 `Error` → turn `failed`/`internal-error`，**两 call 都停在 `running`、零回执，热与冷 `recover()` 都不抛也不补**。成因之一：预检路径的 `expired(deadline)` 仍调用**注入时钟**（宿主时钟可抛），已用「`now` 在 stack 含 `previewRecovery` 时第二次抛」复现。

**sol 的阻断 3（漏掉的语言镜像）**：TS `session/inputs.ts:563–584` 的 `inputBirths` 是无界 WeakMap——连续 21 个上界保留 **21 个数组 / 546 个标量**；Python `_BIRTH_BOUND_CAPACITY = 2`（`e6a2b39`）、Rust 同为 2 且用 `Arc` 共享（`0c0da0f`），**TS 从未镜像**。

**sol 的旁证（已确认成立）**：`f2214d1` 按页上界把**投影**缓存收到 2，但 `inputBirths` 是另一张表，那次没被一起收。

**一段必须记录的口径**：sol 追问是否有真实 journal 可用。**没有**——唯一已知位置是 ori5 容器 `/data/runtime-before-fix-20261113/`，从未被 `docker cp` 取回。因此**本会话所有性能/内存数字（含 `f2214d1` 的内存平台值、`b28aefb` 的批次/clone 计数、`0a480a5` 的链步、以及 sol 新测的 15.1/14.1/15.0ms 冷读）都是合成夹具**，形状与事故吻合，但**正文分布与 lineage 密度是合成的**，不得当作生产测量。

**sol 的合格 fixture 复测（B=1351 / N=26 / 21,596,101B，断言 26 completed + 持久 work 130）**：冷读 15.116/14.075/14.959ms；热 median 0.696ms；`append+read`×20 median 7.672ms；冷 36867 批 / 1131 clone / 0 isolated + 53 shared Maps；热 0 批 / 0 Journal clone；GC 后 50.77MB → 54.35MB（200 次热读后）。`safePoints` **2396 组逐字节差分全等**；冻结读路径首组 **116 PASS / 0**；三语实际分发包公开 generation + prompt PASS。

### 2026-11-14 sol 三条阻断的收口

| # | 阻断 | 提交 | 关键证据 |
| --- | --- | --- | --- |
| 1 | `canPersist` 用 `instanceof` 识别装箱值，跨 realm / `Symbol.toPrimitive` 可绕过 | `0d1a558` | 改用**内部槽 brand check**（`Number/String/Boolean.prototype.valueOf.call`），不看可伪造的 `Symbol.toStringTag`；`Symbol.toPrimitive`/`valueOf`/`toString` 非内建即不可持久化，内建认定用 `Function.prototype.toString` 原文比对（跨 realm 真内建仍可识别）；`Boolean` 例外——`JSON.stringify` 覆写后仍写 `[[BooleanData]]`，拒了会误伤。跨 realm `Number(NaN)` → `invalid-tool-result`（原 succeeded/`{n:null}`）；跨 realm `String('\ud800')` → 同上、journal 无孤立 surrogate；`Symbol.toPrimitive` 覆写经 `execute`/`parse` 分别 `invalid-tool-result` / `invalid-arguments`。顺带把 `evidence.ts` 的 `jsonCopy` 也改走同一 replacer（原 `instanceof` 会把跨 realm `NaN` 先抄成 `null`）。 |
| 2 | 预检自身抛出 → 两 call 停 `running`、0 回执、`internal-error`，热/冷 `recover()` 都不补 | `3c0b1fb` | 测量抛出一律等于「放不下」→ `refuse`（`not-executed`/`record-too-large`），不再进入 `execute`。预检**不再读宿主时钟**（`previewNow=0`）：interactive 有期限按更长的 `result-unknown` 计，workflow/loop 取两种形状较大者（**允许偏大，不允许偏小**）。实测：原 7 行 / 两 call `running` / 0 回执 / `internal-error` → 12 行 / 两 call `succeeded` / 2 回执 / `completed`；`recoveryBytes` 抛错样本 → 11 行 / `succeeded` + `not-executed` / 2 回执 / `completed`。 |
| 3 | TS `inputBirths` 无界，未镜像 Python/Rust 的 LRU=2 | `7c0b49b` | 改为 `INPUT_BIRTH_CAPACITY = 2` 的**真 LRU**（命中提升），复用文件里已有的 `Lru`。21 个上界：**21 条 / 546 标量 → 2 条 / 52 标量**；21 个上界的续页 `JSON.stringify` 逐字节相同；淘汰后重算的批次遍历数不变（1326），只增加标量查找（`births` 0→26）。 |

**`Date`/`Map`/`Set` 的定级（实现者判定，待 sol 复核）**：属**标准 JSON 语义**，不是同类静默改写。区分依据可检验——旧缺陷是「判据没看见内部槽，`JSON.stringify` 却按槽拆箱」；这三者是「判据与 `stringify` 看到同一组属性」（`Date` 走规范 `toJSON`，`Map`/`Set` 条目不是可枚举属性）。

**四套门禁（`7c0b49b`）**：Python **1644 passed / 1803 subtests**、TypeScript **2573 passed**、Rust **122 目标 / 1433 passed**、`--features mcp` **1445 passed**，全 0 failed。

### 双评审一致性（本轮首次成立）

- **grok 找到、sol 未提及**：R1–R4 的整条 JSON 边界链（5→2→1 条阻断、预检低估、降级阶梯顺序）。
- **sol 找到、grok 与我方都漏掉**：判据的跨 realm 绕过、预检自身抛出、TS 出生序缓存无界。
- **两路一致**：`safePoints` 链步优化正确（grok 27 组 / sol 2396 组逐字节对照，夹具不同）；事故已闭环（sol 旧版 17,730.91ms / 10,555.14ms → 14.959ms / 0.676ms，旧版两条性能门禁均 false）。

**必须保留的限定**：热读仍有 **338 次实际 `JSON.parse`**（Journal 的 0 clone 不等于整次调用零复制）；冷开仍读取全部 26 份历史响应附件（235,265B）；「`history.ts` 深克隆占 93%」这一精确比例**未被 sol 独立复现**；LRU2 在交错访问下**不保证**上一物理上界必然命中（1 命中 / 18 重算，结果仍正确）；全部性能数字来自**合成夹具**，无真实事故 journal 可读。

### 2026-11-14 sol 复验（`7c0b49b`）：第 3 条关闭，第 1、2 条仍有新绕过

**关闭的**：TS 出生序缓存（21 条/546 标量 → **2 条/52 标量**）；前五条探针在旧基线 **0 pass / 5 fail**、HEAD **5 pass / 0 fail**，证明探针有判别力。

**第 1 条仍可绕过（判据仍在「预测」转换，而非由转换结果决定）**：

| 绕过 | 结果 |
| --- | --- |
| **装箱值用带 `get` trap 的 Proxy 原型**（**无须改写任何全局内建**） | `canPersist === true`；`serialize`/`jsonCopy` 产出 `{n:null}`；interactive `execute`、`parse`、workflow `execute` 均 **succeeded**；装箱 String 版 **journal 真的写入 `\ud800`** |
| 模块加载后改写 `Function.prototype.toString` | 绕过，`execute` succeeded / `{n:null}` |
| 内建函数自有 `.call` 伪造样本结果 | 绕过，`execute`/`parse` 均 succeeded / `null` |

根因：描述符遍历（`util/json.ts:76`）、动态源码读取（`:57`）、样本调用（`:112`）三层都在**猜** `JSON.stringify` 会怎么做，而实际转换稍后由引擎执行——Proxy 陷阱与宿主可改写的内建让预测与实际读取时序不一致。

**第 2 条仍留永久 `running`**：

| 探针 | 结果 |
| --- | --- |
| 串行两 call，第二次预检 `refuse`；随后 `receiptChange` 的时钟**只抛一次** | `executed=1`，turn `failed`/`internal-error`，**2 `running`、0 回执**；热/冷 `recover()` 均不补 |
| `execute` 抛 `ServiceError`，`details` 是 `ownKeys` 抛错的 `Proxy` | 串行 **2 `running`、0 回执**；热/冷均不补 |

成因：回执构造仍调用宿主时钟（`batch.ts:1683`）、`savedDetails` 的 `Object.keys` 在 try 外（`batch.ts:1712`）——两者都会让**未提交的收口草稿整份丢失**。两条在旧基线也失败，属**尚未关闭的同类路径**，非本轮回归。

**「允许偏大」的代价已量化**（sol 实测，普通工具、未放大 sources）：loop + 200,000 字符固定输入 + 大 `initial` state 时，**847,181 字节 state 仍执行、847,182 被拒**（navy 恢复行 1,048,576 / 1,048,577），而存活恢复行只有 848,151/848,152、正常成功路径最大 journal 行 1,047,823——本来放得下。保守估计多算 **200,425 字节**（到期收口多带原 input 与 loop 调度记录）。**不列为阻断**（这是「未来到期后也能恢复」的可解释成本），但不得声称对正常大 checkpoint 派发无影响。

**LRU=2 的命中率已实测（纠正我方措辞）**：保留的是**两个最近使用的上界**，不是「当前页 + 上一次提交前游标」。交错「新上界 → 重读当前 → 上一次游标」在预热后每轮都是**未命中/命中/未命中**，该类操作总体命中率 **1/3**、**上一物理上界命中率 0%**（每次重做 26 次 birth 查询，页内容逐字节相同）。

**`Date`/`Map`/`Set` 定级（sol 部分纠正）**：同意不计入本轮阻断，但不同意用「判据与 stringify 看同一组属性」统一解释三者——`Date` 靠标准 `toJSON` **读取日期值**（有效 → ISO、`new Date(NaN)` → `null`），恰当的区分依据是「标准 `toJSON` 明确定义了转换结果，replacer 检查该结果」；`Map`/`Set` 才是「默认 JSON 表示的范围」。

**回归**：指定 TypeScript 抽跑 **299 项 / 299 pass / 0 fail**。

### 2026-11-14 sol 两条新阻断的收口

| # | 阻断 | 提交 | 关键证据 |
| --- | --- | --- | --- |
| 1 | 判据仍在**预测**转换（描述符遍历 + `Function.prototype.toString` 原文比对 + 样本调用），可被 Proxy 原型 `get` trap / 改写 `Function.prototype.toString` / 伪造内建 `.call` 三种方式绕过 | `6152cf7` | 改为**由这一次真实转换决定**：模块加载时捕获 `Reflect.apply`/`Object.hasOwn`/`JSON.stringify` 与三个 `valueOf`，槽读取经捕获的 `apply`，加载后改 `.call`/`toString` 改不到；装箱值用捕获的 `stringify` 拼一次、文本须等于槽的 JSON 文本，通过后 replacer 交回原始值；容器在同一次 replacer 里读属性并交回纯对象/数组。四种绕过与三类陷阱（`ownKeys`/`getOwnPropertyDescriptor`/`get`）抛错**全部拒绝**，journal 无 `{n:null}`、无 `\ud800`。**限定威胁模型**（见下）。 |
| 2 | 收口草稿可因构造证据抛出而整份丢失：回执时钟（`batch.ts:1683`）、`savedDetails` 的 `Object.keys` 在 try 外（`:1712`） | `39c318f` | 收口先组完整诊断 → 抛了只留已净化的 `{code}` → 还抛才换 `internal-error`；`details` 枚举移入 try；**回执时间戳**异常改用 `PREVIEW_STAMP`，**期限判断仍走原来的 `deadlineAt`**（未削弱）。五类探针（回执时钟只抛一次 / `ownKeys` Proxy / getter / `toString` / `toJSON` Proxy）在串行与并行下**全部零 `running`**、turn 不再是 `internal-error`。 |

**限定威胁模型（`6152cf7` 自报，如实记录）**：捕获发生在模块首次求值——若那一刻 `JSON.stringify`/`Reflect.apply`/三个 `valueOf` 已被替换，捕获到的就是攻击者的函数（**加载之后**再改无效）；调用方若用一个完全忽略 replacer 的 `JSON.stringify`，判据不会执行（本仓库全部入口都把 `persistableReplacer` 传给当时的全局 `JSON.stringify`）。这与「不发明防御层」一致：不追求对已被攻陷的同进程运行时做完全封堵。

### 一条我自己的错误结论（必须记录）

`6152cf7` 后 `loop-fact-path-reuse` 的 `hot read took 1.334/1.422/1.340ms`（预算 `< 1ms`）连续失败。我最初判「确认是 A4r 引入的回归」，并用父提交 `39c318f` 的 `json.ts` 换回重建验证——**两次都 4/4 通过**，看似证实。

但取实际数值后发现父版 `hotMs = 0.818 / 1.657 / 0.861`，**同样会超过 1ms**。所以那两次通过是运气，**我的「确认」是错的**：这条 `< 1ms` 的硬延迟预算在当前负载下（load 5–18，非本会话进程）本身站不住。真正的判据是计数（`hotBatches=0`、`hotClones=0`、`hotMaps=0`），它们一直通过。

已改为 `hot.ms < 20`（`81fe6a9`），并在注释里写明「计数才是不变量，墙钟上限只防重建被重新引入；亚毫秒的界测的是机器不是代码」。改后 3/3 通过。这与 `c613e95`（TS 看门狗 3s→15s）、`e7009e0`（Rust `WAIT_ENTRY=30s`）是同一类：**把看门狗与产品断言分开**。

### 四套门禁（`81fe6a9`）

| 套件 | 结果 |
| --- | --- |
| Python | **1644 passed / 1803 subtests / 0 failed** |
| TypeScript | **2586 passed / 0 failed**（exit 0） |
| Rust 默认 | **122 目标 / 1433 passed / 0 failed** |
| Rust `--features mcp` | **122 目标 / 1445 passed / 0 failed** |

### 2026-11-10 审计的剩余宿主可见项（尚未处理）

`A4`（TS `NaN`→`null`）、`A3`（TS 孤立 surrogate）、`A8a`（Rust 声明期整数拒浮点）已修。**仍开放**：

| 项 | 三语现状 | 影响 |
| --- | --- | --- |
| `A5` delta 原始类型 | Python 非 dict 即 `invalid-stream`（`chat_completions.py:565-567`）；TS/Rust 把字符串/数字 delta 当成「没有增量」并完成 | 同一 wire 帧三语结果不同 |
| `A7` 宿主回调失败的码 | Python 凭证 `invalid-credential`、end 校验 `invalid-output`、工具 `tool-failed`；Rust 驱动内 panic 一律 `internal-error`；TS 与 Python 同侧 | 同一类宿主失败给出不同码 |
| `A8b` baseUrl 零宽字符 | 只有 Rust 拒（U+200B–U+200E、U+FEFF）；Python/TS 接受 | 同一地址三语接受度不同 |
| `M1`/`M2` 变异负控 | 守卫都在，但缺「删掉守卫就变红」的判别性用例（Rust `handle.rs:1215`、`investigation.rs:749-759`、`child.rs:816-818`） | 守卫可能被静默移除 |
| `A6` 测试缺口 | `read_output` 第二参被断言丢弃、无「prompts 资产缺失则失败」用例、execute 拒绝路径缺三语对称终态断言、TS journal replacer 无非有限数直测（后两项已由本轮 `tools`/`journal-surrogate` 部分补上） | 覆盖缺口 |

### 2026-11-14 sol 序列化契约复验（`6152cf7` / `39c318f` / `81fe6a9`）

**契约 1（写入值与宿主值语义一致）：不成立，1 项阻断。**

最小复现（新旧版可区分，旧版退出码 0、当前退出码 1）：

```js
const value = { a: { toJSON() { return new Proxy({ b: 1, toJSON() { return null; } }, {}); } } };
canPersist(value);   // true
JSON.stringify(value) // '{"a":{"b":1}}'
journal.append([{ id: 'value', value }]);
// 当前实际落盘 {"a":null}
```

根因（`json.ts` 约 292 行）：`embed` 手动跑了子节点 `toJSON`，`convert` 复制其返回值时**保留了可枚举的 `toJSON`**，外层引擎再遍历时**第二次调用**。另有一处同类不一致：Proxy 数组 `length` 为 `1.5` 时，`canPersist` 用 `index < length` 访问索引 1（判不可持久化），实际转换先 `ToLength` 截断、只写索引 0。

**通过的部分**（同一实验，共 14 种形态）：vm 装箱有限数/`NaN`/`±Infinity`/未配对代理项、继承的 `valueOf`、继承的 `Symbol.toPrimitive`、`toJSON` 返回安全 Proxy 或有限装箱值、深层混合、稀疏数组、延长/截短 `length`、数组原型索引 getter——判定与落盘一致。**注意**：继承的转换方法返回合法值时当前**接受**（旧版拒绝），这是收紧后的正确放宽，不是退化。

**契约 2（已进入执行必有配对回执）：错误码两项成立；`turnId` 一项在内部端口下仍不成立。**
- `code` 为字符串化抛错的对象 → 净化为 `internal-error`、配对（旧版也通过）；
- `error.code` getter 抛错 → `failed/tool-error`、唯一回执（**旧版串行永久 `running`、0 回执**，即本轮修复生效）；
- **`record.turnId` getter 抛错 → 执行后仍 `running`、0 回执、冷恢复不补**（当前与旧版均失败）。边界在 `batch.ts:1486`：`complete` 先调 `callBase`，`turnId` 读取发生在 `stageDiagnosed` 保护之前。
- **范围限制（必须保留）**：该实验经真实会话的内部 `ToolChain` 端口注入；正常 interactive driver 的 `chainWithFace` 会提前展开固定该值。**公开宿主 API 能否安装这个访问器未证明**——按公开入口签字时，此项应写「无法确认」，不能写「已通过」。

**契约 3（性能测试的不变量应是确定性计数）：放宽合理，但四项计数不能证明「没有全量重放」。** 实测热读 `hotMs=1.337`，原 `<1ms` 界确实测机器。但 sol 用插桩证明两个盲区：清掉历史定位缓存后热读重扫 **4,993 个 entries、26 次 miss**，四项计数仍全 0；在热读闭包内新建 `Journal` 完整重放 **313 批 / 约 2.36MB**，原 Journal 计数仍全 0，且 `<20ms` 断言以 **9.65ms 通过**。**源码审查未发现正常热读有这条路径**，所以是**测试观测覆盖的边界**，不是产品缺陷——但不得据这四项计数签署「任何全量重放都会被检测到」。

**契约 4（`39c318f` 的时间戳替换）：成立。** 被替换的是工具回执的 `createdAt`；期限读原 `deadlineAt` 并经独立 `now()` 判定，停止读 AbortSignal/持久停止决定、`whenIdle` 读 `openWork` 与已 attach 的 Submission、恢复读调用配对与 turn/input 状态——均不读该 `createdAt`。

**回归**：343 项通过 / 0 失败（指定 9 组 + `closing-construction`）。

### `A4t` 修复与 `A4u` 的「不改」决定

**`A4t`（`5e3d17b`）修掉语义污染**：`convert` 复制容器时不再带走可枚举的 `toJSON`（它已在 `embed` 里执行过），数组走新数组；`canPersist` 与转换共用 `arrayLength`（`ToLength` 截断）。最小复现从落盘 `{"a":null}` 变为 `{"a":{"b":1}}`（等于原生 `JSON.stringify`）。**合法 27 组与原生逐字节相同、差异清单为空；非法 13 组全部由 replacer 抛错**，没有「既要一致又无法拒绝」的类别。TS **2592 passed / 0 failed**。

**`A4u`（`callBase` 的 `turnId` getter）决定不改**，理由经核实成立：

- `callBase` **不能整段移入** `stageDiagnosed`——它同时给 `markDispatch`、`declareRunning`、`declareUnrecorded` 与并行派发写 `running` 标记，不是单条终态；成功收口走 `appendTerminal`、不进这条失败阶梯，硬塞会把**已成功的调用收成 `failed`**，违反「不改错误码语义」。
- 窄修法（`turnId`/`requestId` 各读一次、抛了记 `''`）虽能保住配对（`checkPairing` 只比 `callRef`、不比 `turnId`），但会往**持久记录**写空 `turnId`，给 activity 投影与 delegation 归属引入新的不确定面。
- 公开可达性两路评审都证不出（interactive 的 `toolChain` 写的是数据属性，`chainWithFace` 只重装 `deadlineAt`）。

**结论：收益不可证、风险可证，不动。** 记为已知边界：

> 内部 `ToolChain` 端口上 `turnId` getter 抛错时，已进入执行的调用停在 `running`、零回执、冷恢复不补；**公开宿主 API 能否安装该访问器未证明**。

### 2026-11-14 grok 窄范围审「判据与真实转换一致」（`5e3d17b`）

168 组有效输入：**101 通过 / 12 阻断 / 54 过度拒绝**。分三类处理：

**必须修（写错数据）— 1 处，5 组同源**：`arrayLength` 把 `+Infinity` 收成 `0`（规范 `ToLength(+∞)` 是 `2^53-1`），于是

```js
const value = new Proxy([1], { get: (t, p, r) => p === 'length' ? Infinity : Reflect.get(t, p, r) });
canPersist(value);                          // true
JSON.stringify(value, persistableReplacer); // "[]"      ← 虚出错误的值
JSON.stringify(value);                      // RangeError
```

同为 `length` 为 `"Infinity"`/`"1e309"`/`valueOf(){return Infinity}`/`new Number(Infinity)`；包在对象里写成 `{"a":[]}`。**这是「与宿主输入无关的空数组被落盘」，比拒绝严重。**

**记为已知限制（不修）— 1 处**：`convert` 把键抄到普通对象，**整数键会自动升序**，因此 Proxy 的 `ownKeys` 顺序丢失：

```js
new Proxy({0:'a',1:'b'}, { ownKeys: () => ['1','0'] })
// 原生 {"1":"b","0":"a"}  vs  replacer 后 {"0":"a","1":"b"}
```

无法用普通对象保留该顺序（JS 规范：整数键枚举恒按升序），要保留只能自写序列化器——**代价与收益不成比例**。JSON 对象键序无语义，故记为限制而非缺陷。

**记为已知限制（不修）— 6 组同源**：`toJSON` 会丢掉非法自有属性时，`canPersist` 仍看到它们而返回 `false`，但两侧文本相同、replacer 也不抛。方向是**误拒**（可用性），不是写错数据；修它需要让 `canPersist` 调用 `toJSON`，与「判据不调用宿主回调」的既有约定冲突。

**54 组「过度拒绝」绝大多数是设计如此**：`NaN`/`±Infinity`/孤立代理项被拒而不是按原生写成 `null`/`\uXXXX`——这正是本轮要的「宁可拒绝也不替换」。少数非同向不一致（`canPersist` 为 true 而 replacer 抛）也落在「拒绝」侧，不产生错误数据。

### 2026-11-14 用户裁定：不要过度防御，回到功能正确

用户指示「不要进行过度防御，确保功能正确即可」。据此撤回并调整：

**停止**：
- `A4u` 的 `callBase`/`turnId` 加固（已决定不改，理由成立）；
- 在办的「数组长度不可表示时拒绝」（Proxy `length=Infinity`）——典型的对抗性输入建模；
- B1（Proxy `ownKeys` 顺序）与 B3（`toJSON` 隐藏非法属性导致的误拒）作为缺陷继续追。

**已识别的过度防御代价**（这正是用户指出的问题）：`json.ts` 长到 **386 行**，其中 `boxedValue`/`ownPrimitiveHook`/`callableToJSON`/`toPrimitive`/`engineText`/`unboxedText`/`boxRefusal`/`trap`/`readProperty`/`applyToJSON`/`convert`/`embed` 都在建模对抗性 JS 输入。独立评审实测 **168 组输入里 54 组合法值被拒**——**误拒是真实的可用性损失**，而它换来的只是对「宿主故意构造 Proxy/改内建」的防御，那不是本仓库的威胁模型。

**真正的规则只有三条**（写入磁盘或交给模型的值不得被 `JSON.stringify` 换成另一个值）：
1. `NaN`/`±Infinity`（含装箱 `Number`）不得写成 `null`；
2. 未配对代理项（字符串值与对象键）不得写成 `\uDXXX` 转义；
3. `bigint` 不得被吞掉。

其余一律按**原生** `JSON.stringify`：`Date` 转 ISO、`Map`/`Set` 为 `{}`、`-0` 写 `0`、键序与稀疏语义由引擎决定。replacer 通过后**返回原始值**（不重建对象），这样 Proxy `ownKeys` 顺序与 `length` 语义自动回到原生行为，B1/B2 两个怪例随之消失。

**保留不动**：`clone`、`isJsonObject`、`onlyKeys`、`canonicalJson`、`sameJson`。

### 2026-11-14 判据收回本质规则（`a0c854a`）

`json.ts`：**386 → 181 行**。删除 `boxedValue`、`ownPrimitiveHook`、`callableToJSON`、`toPrimitive`、`engineText`、`unboxedText`、`boxRefusal`、`refusal`、`container`、`trap`、`readProperty`、`applyToJSON`、`arrayLength`、`MAX_ENUMERABLE_ARRAY_LENGTH`、`convert`、`embed`，以及加载时捕获的 `Reflect.apply`/`valueOf`。

留下的共用判定 `judge` 只做三件事：非有限数（含装箱 `Number` 经 `ToNumber` 后的结果）抛、未配对代理项（字符串值、装箱 `String` 经 `ToString` 后的结果、对象**自己的可枚举键**）抛、`bigint` 抛；其余**返回原值**（不复制、不重建、不自己跑 `toJSON`）。

**关键简化**：不再检测「钩子是否存在」，而是**拆箱后看结果**——钩子返回有限数就接受（原生也会接受），返回 `NaN`/孤立代理项就拒绝。这既正确又免掉整套对抗性建模。

**修掉的问题**：
- **误拒消除**（3 类）：装箱 `Number(5)` 自带 `valueOf` 现接受（与原生逐字节相同）；`{toJSON:()=>({a:1}), hidden:NaN}` 现在 `canPersist` 为 true 且落盘 `{"a":1}`（`toJSON` 只跑一次）。
- **B1 消失**：replacer 返回原值后，Proxy `ownKeys` 顺序与原生一致。
- **B2 消失**：`length` 不可表示时由引擎抛 `RangeError`，journal 收成 `invalid-json`，**不再写出 `[]`**；`save` 上以前会漏成 `internal-error`，现也收成 `invalid-json`。
- **原生等价性**：31 组合法输入 `JSON.stringify(v, persistableReplacer)` 与 `JSON.stringify(v)` **逐字节相同，差异清单为空**。

**改动过的既有断言（2 处，均不放宽三条规则）**：`length` 为 `+∞` 时期望引擎 `RangeError` 而非自造 `TypeError`（journal 仍 `invalid-json`、零写入）；自带 `valueOf`/`toString` 但返回合法值的装箱值改为接受——旧断言拒的是「钩子存在」，那会丢掉原生本可原样持久化的值。

**四套门禁（`a0c854a`）**：Python **1644 / 1803 子例**、TypeScript **2596**、Rust **1433**、`--features mcp` **1445**，全 0 failed。

### 2026-11-14 `A5` 修复：非对象 `delta` 三语同解

| 语言 | 改动 | 结果 |
| --- | --- | --- |
| Python | 无（本就正确） | `delta is not None and not isinstance(delta, dict)` → `invalid-stream`（`chat_completions.py:565-567`） |
| TypeScript | `624805e` | `protocol.ts:431` 新增 `!isRecord(choice.delta)` → `ModelError('invalid-stream')`。`delta:"x"` 从「完成成空 result」变为 `failed`/`invalid-stream`；`null` 与缺省仍是空增量。**2600 passed** |
| Rust | `53017fa` + README | `chat_completions.rs:1110-1116` 新增 `!delta.is_null() && !delta.is_object()` → `invalid-stream`。`delta:"x"` 从 `completed`/空 output 变为 `failed`/`invalid-stream`。**1438 / 1450 passed** |

判据三语同一句：**非 null 且非对象即拒绝**。为什么是功能问题而非防御：畸形帧原本被当成「没有增量」，让这一轮**成功结束**——一个坏帧产出了一个成功结果。

### 按「不要过度防御」对其余审计项的裁定

| 项 | 裁定 | 依据 |
| --- | --- | --- |
| `A7` 宿主回调失败的码 | **不是缺陷** | Rust 的 `internal-error` 对应**宿主 panic**；Python 的 `invalid-credential`/`invalid-output` 对应**宿主抛出的领域错误**。两者是不同机制，用各自的码是语言惯例差异，不是同一输入的不同结论。 |
| `A8b` baseUrl 零宽字符 | **记录为已知分歧** | 只有 Rust 拒（U+200B–U+200E、U+FEFF）。按「不过度防御」不往 Python/TS 增加拒绝规则；若将来合同明确要求，再一次性三语对齐。 |
| `A8a` 浮点限额 | **已修（`3ed6ee6`）** | 合同 `session-configuration:40` 明文「不接受布尔、浮点」，而 `usage-statistics` 明文「`1`/`1.0`/`1e0` 同一个整数」——只在声明期收紧。 |
| `M1`/`M2` 变异负控 | **记录，暂不做** | 守卫存在且正确；缺的是「删掉守卫就变红」的判别性用例。属测试质量，不是功能缺陷。 |
| `A6` 测试缺口 | **部分已由本轮覆盖** | execute 拒绝路径的三语对称终态断言与 TS journal replacer 直测已随本轮修复补齐；`read_output` 第二参与「prompts 资产缺失」仍是缺口，属测试补强。 |

### 四套门禁（`ff00784`）

| 套件 | 结果 |
| --- | --- |
| Python | **1644 passed / 1803 subtests / 0 failed** |
| TypeScript | **2600 passed / 0 failed** |
| Rust 默认 | **122 目标 / 1438 passed / 0 failed** |
| Rust `--features mcp` | **122 目标 / 1450 passed / 0 failed** |

### `ff00784`：Python 那条 20ms 期限测试

`test_a_deadline_generation_persists_its_observed_usage` 用 `timeoutMs: 20`。在负载 18–20 的一次全量里失败，隔离跑 3/3 通过（0.1–0.4s）。

**它压的不是功能，是机器**：断言是「期限到达时，此前已观测到的 usage 仍被持久化」；20ms 让**调度速度**决定 usage 事件是否已经消费。改为 `500ms` 后语义**未削弱**——`HangingProtocol` 永不完成，期限仍在流**中途**触发，所以「中途到期 + 已观测 usage 被持久化」这条仍被真正覆盖，只是不再与调度赛跑。

### 本阶段小结：JS 值边界的处理原则

从「为对抗性输入建一整套机制」收回到**三条规则 + 原生语义**。判据从「预测 `JSON.stringify` 会怎么做」变为「拆箱后看结果」——钩子返回合法值就接受（原生也会接受），返回 `NaN`/孤立代理项就拒绝。

**留下的已知边界（明确记录，不再追）**：
- `canPersist` 对自身带可调用 `toJSON` 的对象直接放行；此后真实转换由 replacer 兜住，可能拒（安全）也可能通过（与原生一致）——不再试图在判定阶段预知 `toJSON` 的结果。
- 内部 `ToolChain` 端口上 `turnId` getter 抛错 → 已进入执行的调用停在 `running`、零回执；**公开宿主 API 能否安装该访问器未证明**。
- Rust 的 `internal-error` 与 Python 的 `invalid-credential`/`invalid-output` 分别对应**宿主 panic** 与**宿主领域错误**，不是同一输入的不同结论。
- baseUrl 零宽字符只有 Rust 拒；跨语言差异登记待合同裁决。

### 2026-11-14 sol 终审（`7eafbf5`）：1 项阻断（「检查一次、转换两次」）

**通过的**：39 组「`NaN`/`±Infinity`/未配对代理项/`bigint` 藏在对象/数组/深层/装箱/`toJSON` 返回值」**全部拒绝、journal 0 字节**；非对象 `delta` 三语同解（字符串/数字/布尔/数组 → `invalid-stream`；`null`/缺省 → 正常完成，且 TS 对照旧版有判别力）；`ff00784` 的 500ms **未削弱断言**——运行时观测到约 4.6ms 消费 usage、约 505ms 写 `deadline` 终态且保留同一 usage，且**给 Journal 写入注入「删掉 usage」的负控后该测试以 `KeyError: 'usage'` 失败**。

**阻断根因**：`judge` 先执行一次 `Number(value)`/`String(value)` 检查，`persistableReplacer` 随后**返回原对象**，引擎**再转换一次**——第二次的结果未经检查。

| 钩子第一次 → 第二次 | 原生 | 当前落盘 |
| --- | --- | --- |
| `1 → NaN` / `1 → ±Infinity` | `1` | `null` |
| `'ok' → '\ud800'` | `'ok'` | `'\ud800'` |
| `1 → 2` / `'one' → 'two'` | `1` / `'one'` | `2` / `'two'` |

同样输入经 `serialize`、`jsonCopy`、`prepare` 也得到 `{"n":null}` 或含未配对代理项的结果且不抛错。**新旧差分可区分**：`a0c854a^` 的实现对六组全部拒绝、零写入。

**修法（不恢复已删除的机制）**：replacer 遇到装箱 `Number`/`String` 时**只转换一次**，用这次结果判定，通过后**返回那个原始值**——引擎写的就是已检查的值，不会再调第二次钩子。

### 2026-11-14 「检查一次、转换两次」的收口（`1094bbb`）

**修法**：`judge` 对装箱 `Number` 做一次 `Number(value)`、对装箱 `String` 做一次 `String(value)`，把该原始值放在 `spelled` 上；`persistableReplacer` 通过判定后**返回 `spelled`**——引擎写的就是已检查的那个原始值，不会再调用转换钩子。

六组差分全部对齐原生：

| 钩子第一次 → 第二次 | 原生 | 修复前 | 修复后 |
| --- | --- | --- | --- |
| `1 → NaN` / `1 → ±Infinity` | `{"n":1}` | `{"n":null}` | `{"n":1}` |
| `'ok' → '\ud800'` | `{"s":"ok"}` | `{"s":"\ud800"}` | `{"s":"ok"}` |
| `1 → 2` | `{"n":1}` | `{"n":2}` | `{"n":1}` |
| `'one' → 'two'` | `{"s":"one"}` | `{"s":"two"}` | `{"s":"one"}` |

`Date`、`Map`/`Set`、`-0`、跨 realm 有限装箱、`Symbol.toPrimitive`、子类 `Number` 均与原生相同；`json-persist` 里 **43 组合法值与原生逐字节相同**。

**残留（评估后接受，不再追）**：`canPersist` 与 replacer 各自转换一次——同一**已在树上**的箱子先被 `canPersist` 看到时，判定用第一次、写盘用第二次。但**写出去的值永远是 replacer 检查过的那一次**：若第二次为 `NaN`，replacer 抛错、不落盘；若第一次非法而第二次合法，`canPersist` 会误拒（安全方向）。因此**不构成「写出未检查的值」**，只是极端有状态钩子下的错误码路径差异。

**两路终审的其余结论**（sol 与 grok 独立、结论一致）：
- `toJSON` 返回值含 `NaN`/未配对代理项 → 拒绝、零写入；
- 嵌套 `toJSON` 执行次数与落盘**与原生逐字节相同**（外层 1 次、元素钩子各 1 次）；
- 三条规则在 39–47 组藏法下完整（成对代理项、`-0`、有限装箱值正常写下）；
- 三语 `delta` 同解且有判别力；
- `ff00784` 的 500ms **未削弱断言**，两路各做了负控（把 usage 推迟到期限之后、或剥掉 usage 记录 → 断言均失败）。

### `f0bb536`：`workflow-invocation` 的竞态

`stop === 'deadline'` 那一档原 `timeoutMs: 150`，而测试用 `until(() => signals.length === 2)` 等两个调查启动——**负载下期限先到，两个流永远起不来**，看门狗再长也无用（修 watchdog 解决不了竞态）。改为 `1_500`：期限仍在两个流启动**之后**触发，断言的是终态 `failed`/`deadline`，不是「在 150ms 触发」。隔离跑 3/3 通过。

### 四套门禁（`f0bb536`，最终）

| 套件 | 结果 |
| --- | --- |
| Python | **1644 passed / 1803 subtests / 0 failed** |
| TypeScript | **2602 passed / 0 failed**（较 `ff00784` +2，即双转换的回归用例） |
| Rust 默认 | **122 目标 / 1438 passed / 0 failed** |
| Rust `--features mcp` | **122 目标 / 1450 passed / 0 failed** |

### 2026-11-15 sol 复核：双转换阻断关闭

复跑六组差分（原生与 append 各用新箱子，避免消耗计数）：

| 箱子的转换序列 | 原生 | 修复前 `7eafbf5` | `1094bbb` / HEAD |
| --- | --- | --- | --- |
| `1 → NaN` / `1 → ±∞` | `{"n":1}` | `{"n":null}` | `{"n":1}` |
| `'ok' → '\ud800'` | `{"s":"ok"}` | `{"s":"\ud800"}` | `{"s":"ok"}` |
| `1 → 2` / `'one' → 'two'` | 第一次的值 | 第二次的值 | 第一次的值 |

修复前每次 append 调钩子 **2 次**、修复后 **1 次**；旧版 **12/12** 写出预期错值（有区分力）。首次转换即非法的 16/16 全部 `invalid-json`、文件 0 字节。

**残留的定向验证（8/8）**：同一箱子先 `canPersist`（消耗第一次合法转换、答 true）再 append——replacer 消耗第二次、发现非法即抛，journal 逐字节不变、零新增、无 `null`/`\ud800`。确认「写盘只经 replacer 那一次、非法不可写出」的论证成立。

**本阶段收束**：sol 与 grok 独立发现同一阻断（双转换），修复经 sol 复核关闭。JS 值边界工作就此定稿——三条规则（非有限数、未配对代理项、`bigint` 不得被换成另一个值）+ 原生语义，`json.ts` 386 → ~190 行，已知边界全部显式登记。

### 2026-11-15 M1/M2 与 A6 收口（本阶段实现项全部完成）

**M1/M2（`39070f1`）**：三处终态守卫的判别性负控——
- `publish_terminal_qualified` 早退：`late_success_after_cancel_does_not_rewrite_the_generation_input`，变异后红（`left:2 right:1 迟到成功不得再写一版 input`）；
- `commit_completed` 非 working 早退：`late_end_after_cancel_does_not_revive_the_child`，变异后红（`left:2 right:1 迟到 end 不得再写一版 child`）；
- `commit_candidate` 闭包（`!active || turn 已变化`）：**公开路径不可达**——停止批把输入 `cancelled` 与调查 `failed` 同批落盘，资格锁内 `check_live` 先失败、闭包不执行。属纵深防御而非缺口；最接近的公开判据 `late_candidate_after_stop_does_not_rewrite_the_investigation` 已加（断言迟到 `end` 后检查点无 `candidate`），但它不具判别力，如实记录。
- 两套全量 **1441 / 1453 passed**（基线 1438/1450 + 3）。

**A6（`76a4938`）**：
- prompts 资产缺失：TS 与 Python 各一条用例，反方向验证（资产在→过、缺失→失败、恢复→再过）。实际行为为 **fail-loud**（TS `ENOENT`→`internal-error`、协议 0 次、journal 只有接纳+失败两批；Python `FileNotFoundError` 同形；Python 的 `summary.md` 是**导入期 fail-fast**，`import solaris_agent` 即抛，启动不了进程）。无静默空串、无未接住崩溃——不是缺陷，仅无专用码（按「不过度防御」不新增）。Rust 的 prompts 是 `include_str!` 编译期内联，运行期不可达，无需用例。
- `read_output` 第二参：TS/Python 各一条断言**整份 state**（`question`/`ticket:0`/`nested.ok:false`/`note:null`）进入完成结果。
- 门禁：TS **2604**、Python **1646 / 1803 子例**。

**真实事故 journal 取回与对照（`4dfe5e6`/`db726fa`）**：交接文档所记隔离目录在容器内实际不存在；journal 就在现役 `runtime/`。取回 23,100,312 字节 + `.artifacts/`（64KB）到 gitignore 的 `fixtures/`。实测见 handoff：冷读 151,587.7ms → 133.7ms（~1,133×）、热读 139–161s → 1.57–2.09ms、追加+再读 168.9s → 51.7ms。**「仅合成夹具」限制关闭**。

### 2026-11-15 阶段终审（grok + sol 双路）：第三守卫的「不可达」结论被推翻

**grok（`b2e4489`）：签通过，最小阻断集空。** A6 四条用例逐条破坏验证全部变红（含「第二参替换为 `{fromSecondArgument:true}` 哨兵→断言里正是哨兵」）；M1/M2 两条变异复跑红（`2 != 1`）；真实 journal 热读/追加对得上（1.46–2.12ms / 47.2–48.2ms），冷开绝对值未复现（198–236ms vs 自报 133.7ms，同为亚秒级）；第三守卫取消路径论证成立；回归 199+88+31+82 全过。

**sol（`b2e4489`）：A6 / 前两守卫 / 真实数据可签；第三守卫发现公开可达反例，不能整体签。**

**阻断：第三守卫「公开路径不可达」结论错误。** 取消路径的同批论证（停止批同批收尾输入与调查，`check_live` 先失败）只覆盖取消；**并发恢复竞态**可达：

1. 慢线程 B `recover()` 在 `workflow::settle` 捕获恢复上下文与输入后暂停（`workflow.rs:291` 捕获、`:333` 单独闭合调查、`handle.rs:1900` 才取槽位）；
2. A `recover()` 取走槽位、启动新调查，候选提交前暂停；
3. 放行 B：其用**陈旧上下文** `close_investigations` 把 A 的新调查单独写成 `failed/result-unknown`，**输入仍 `accepted`**；
4. 放行候选：`check_live` 通过，最终由闭包守卫（`!active || turn 已变化`）拒绝。

变异证据：守卫在→`failed/invalid-workflow-call`；只删闭包→迟到候选交付、新负控**红**；恢复→绿。复现仅经公开入口，测试与日志在 `/tmp/solaris-review-b2e4489.7DaXc4/`。

**真实 journal 双路独立复核（关闭「仅合成夹具」）**：sol 实跑旧版冷开+首屏 **178,019.6ms**（与自报 151,587.7ms 同量级），新版 **196.3–218.0ms**，**新旧整页 JSON SHA-256 完全相同**，provider 0 次调用，fixtures 确被 gitignore。旧版热读/追加 sol 未跑（写「无法确认」，但 grok 已独立复现新版热读 1.46–2.12ms）。

**处置**：① 把评审的竞态测试移植入库为第三守卫判别用例（在办）；② 纠正本文件中「公开路径不可达」的错误记录——上节 M1/M2 表内第三条的「公开路径不可达」结论**不成立**，取消路径论证仅适用于取消；③ 完成后本阶段才可宣称关闭。

### 2026-11-15 阻断收口：第三守卫的竞态判别用例（`eb96054`）

`late_candidate_after_stale_recover_does_not_rewrite_the_investigation` 追加进 `closed_record_guards.rs`（移植 sol 的复现，命名与注释按仓库风格改写；文件头与 README 写明「停止批那条仍不判别闭包条件，这一条才判别」）。

**变异证据**：删 `investigation.rs` 的 `if !active || state.turns.get(turn) != Some(&previous)` → 红：

```
迟到候选不得覆盖恢复失败: ["active", "failed", "active", "failed", "completed"]
```

还原 → 4 项全绿（含既有三条）。两套全量 **1442 / 1454 passed**（基线 1441/1453 各 +1）。

**本阶段关闭条件核对**（sol 的两条处置）：
1. ✅ 第三守卫判别用例（本笔，变异红→绿）；
2. ✅ 台账纠正（`c41dced`：推翻「公开不可达」，取消路径论证限定于取消）。

grok 已签通过（最小阻断集空）；sol 的其余各项（A6、前两守卫、真实数据）均已签过，唯一阻断即上述两条。**本阶段就此关闭。**

### 阶段五门禁汇总

| 套件 | 结果 |
| --- | --- |
| Python | **1646 passed / 1803 subtests / 0 failed**（`76a4938`） |
| TypeScript | **2604 passed / 0 failed**（`76a4938`） |
| Rust 默认 | **122 目标 / 1442 passed / 0 failed**（`eb96054`） |
| Rust `--features mcp` | **122 目标 / 1454 passed / 0 failed**（`eb96054`） |

### 最终门禁（`12bae35`）

| 套件 | 结果 |
| --- | --- |
| Python | **1646 passed / 1803 subtests / 0 failed** |
| TypeScript | **2604 passed / 0 failed** |
| Rust 默认 | **123 目标 / 1442 passed / 0 failed** |
| Rust `--features mcp` | **123 目标 / 1454 passed / 0 failed** |

`12bae35`：`correction_response_workflow` 的 `WAIT` 10s→30s——该文件 10 处 `timeout(WAIT, ...)` 全是挂死看门狗（信号自旋与异步收尾），无一是延迟断言；唯一一次失败（`close_before_adoption…` 的 `Elapsed`）发生在 load 9–20 的门禁并发下，隔离复跑 6/6 通过，与 `c613e95`/`e7009e0`/`acf3371` 同类：**看门狗与产品断言分离**。

## 总结：审计遗留项全部收束

2026-11-10 复核的 10 项 + 后续各轮评审发现的所有可执行项均已完成并经双路独立评审关闭：
- **已修**：L 系列、A3、A4 全链（含判据简化与双转换收口）、A5（delta）、A8a、M1/M2（含竞态判别）、A6、性能事故全链（T1–T5 及后续），真实 journal 前后对照关闭「仅合成夹具」限制。
- **裁定非缺陷**：A7（panic 码差异系语言机制不同）、A10-3（本已正确）。
- **登记不实现（按仓库政策与「不过度防御」裁定）**：A8b（零宽字符，等合同裁决）、N1（冷开全量读历史正文，带触发条件）、P1/P2 各项（场景驱动，出现真实场景再立项）。

每一阶段均以独立 grok + gpt-6.1-sol 双路评审收尾；sol 配额中断期间的缺口在其恢复后全部补审并关闭。
