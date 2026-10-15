# 权限、审批与沙箱边界：五个源码历史案例

审计基线：`deepseek-ai/deepseek-harness@571902028a75c64c1d767f4ae5fd099485f0ddf0`。本文仅静态读取本地完整 Git history、修复提交与其第一父提交的 diff、基线实现和测试；未执行项目代码、测试或攻击 PoC。下述“历史失败”是提交差异及回归测试支持的失败机制，不等同于已发生的生产入侵。所有本文引用的修复 SHA 均已用 `git merge-base --is-ancestor <sha> 571902028a75c64c1d767f4ae5fd099485f0ddf0` 验证为基线祖先，退出码为 0。

配套专题：[权限继承、子智能体与协作生命周期](authority-and-subagents.md)。

## 先明确三个不能混淆的轴

1. **`approval='never'` 是拒绝需要审批的请求，不是无人审批时自动放行。** 当前 `ApprovalService.decide` 在派发 answerer 前检查有效 policy，直接返回 `rejected`；`ask` 的无 answerer、异常和非词表返回均归一为 `unavailable`。[审批实现](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/interaction/user-approval/src/index.ts#L267-L305)
2. **执行端确实消费拒绝。** ToolRegistry 的 pre-execute 默认允许，只有 gate 返回 `ask` 才调用审批；仅 `allowed-once` 被转为 `allow`，三种非授权结果均转为 `deny`，拒绝在进入 tool body 前返回错误。升级 helper 也只对 `allowed-once` 返回更宽 mode，其余抛错。请求与 standing mode 相同则不算升级，不询问批准。因此 `never` 不会阻止已被 standing sandbox 允许、且没有其他 `ask` gate 的普通操作，也不会把它们全部置为只读。[执行 gate](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1501-L1545)、[审批结果转换](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1735-L1775)、[升级检查及错误](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox/src/escalation.ts#L171-L206)
3. **scope 是注册可见性、事件路由及资源所有权，不是恶意插件隔离。** 当前 carrier 按对象身份及父链过滤，但无 tag 的 listener 全局可见，`global: true` listener 还能绕过 scope 过滤；同进程插件拿到服务仍属于可信代码。这里没有 OS 进程、文件或网络权限拦截。[scope 实现](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/src/index.ts#L158-L203)、[明确测试 global 语义](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/scope/tests/scope.spec.ts#L92-L154)

当前 `never` 的测试不仅检查返回值，也检查 eager-grant answerer 在 service 前注册、service 后 `prepend` 注册都没有被咨询；session override 可覆盖配置默认值。[测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/interaction/user-approval/tests/approval.spec.ts#L409-L455)

## 案例一：审批对象与审计记录在异步边界分裂；历史防御后来收缩为可信调用契约

### 历史证据

- 修复：[`3529b3c166955d9bc111a7d7d74873b18b531870`](https://github.com/deepseek-ai/deepseek-harness/commit/3529b3c166955d9bc111a7d7d74873b18b531870)，`fix(scope): close final ownership races`。
- 已核对的 parent：`e6c7522a75570b3945851e91713e7afc01193d4d`。旧 `request()` 用 `req.agent.session` 写 asked，`await decide(req)` 后再次读取 `req.agent.session` 写 decided；没有接受时快照。[父版本源码](https://github.com/deepseek-ai/deepseek-harness/blob/e6c7522a75570b3945851e91713e7afc01193d4d/packages/ui/user-approval/src/index.ts#L373-L390)

**最小失败反例。** 调用者以 A agent 发起请求，函数返回 pending promise 后、answerer 派发微任务前，将同一个 `req.agent` 改为 B，同时替换 toolName/callId/reason/signal。旧实现可以在 A 的日志写 asked，却向 B 的 scope 派发问题，最终向 B 写 decided；得到的“批准”与审计问题不再绑定同一对象。另一路：Session 已把 asked 压入日志，但同步 observer 抛错，旧控制流中止，配对 decided 不再生成。

**修复机制。** 提交同步读取字段、浅冻结 accepted request，并捕获唯一 session；异步阶段只用此快照。对审计 append 区分“提交前失败”和“日志已增长后的 observer 异常”，仅后者被包含，从而继续完成配对。它保留 agent/signal 的对象身份，而非深拷贝活能力。[修复源码](https://github.com/deepseek-ai/deepseek-harness/blob/3529b3c166955d9bc111a7d7d74873b18b531870/packages/ui/user-approval/src/index.ts#L384-L447)

**测试来源。** 同提交测试真的在微任务前替换请求字段，断言 A 收到问题、B 无审计、accepted 不是原对象且被冻结；同时覆盖 asked/decided observer 抛错和提交前失败。[历史回归测试](https://github.com/deepseek-ai/deepseek-harness/blob/3529b3c166955d9bc111a7d7d74873b18b531870/packages/ui/user-approval/tests/approval.spec.ts#L81-L210)

### 当前基线的实际保证、代价与残余

必须记录后续 **[`02ca71db5755e1a55fffbdd37586eda4749ece2a`](https://github.com/deepseek-ai/deepseek-harness/commit/02ca71db5755e1a55fffbdd37586eda4749ece2a)**（parent `28e04ff4fbbd2d801494ec5b15e784d884615808`）：它有意删除同进程审批对象的快照与运行时固定字段校验，改为借用 readonly 请求。因此不能把上面的 Object.freeze 防篡改当成 HEAD 保证。

- 当前 request 捕获 session，两个审计 append 留在同一日志；但异步 dispatch 仍借用 `req`，并读取 `req.agent`。TypeScript readonly 不是运行时冻结。一个恶意或违约同进程调用者仍可改变请求内容或路由；这应归类为**明确缩小的信任边界**，不是宣称当前对不可信插件安全。[当前 request 与 readonly 参数](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/interaction/user-approval/src/index.ts#L107-L131)、[当前接受及派发](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/interaction/user-approval/src/index.ts#L197-L305)
- observer containment 已迁至 Session 的提交路径：先 log.push，再逐 listener 包含同步/异步异常；审批仍拒绝提交前失败。[Session commit](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/session/src/index.ts#L876-L895)、[observer 包含](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/session/src/index.ts#L400-L414)、[当前审批测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/interaction/user-approval/tests/approval.spec.ts#L86-L178)
- 代价：原修复增加快照、冻结和异常分类；当前简化降低此成本，但要求所有同进程调用者遵守不可变契约。保留的 open-turn 前提会拒绝 idle 审批；pre-commit audit failure 使操作不可用。
- 审计是**内存 append commit**，不是批准返回前 fsync 的证据。Session 明确异步缓冲持久化，审批两次 append 中间还存在 await；进程崩溃、turn 在等待期间关闭、后续持久化失败不能由这组测试排除。[append 非阻塞持久化](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/session/src/index.ts#L761-L767)

**可迁移经验：** 将“问题身份”“授权结果”“审计提交”绑定于同一接受对象；若为了可信插件模型撤销运行时防御，必须同步撤销对应安全宣称。

## 案例二：路径重新检查通过，却写回旧身份，形成反向 TOCTOU

### 历史证据

- 修复：[`2530bf8aa3bc3fca2fb3a4e2ade0494e556ab1f2`](https://github.com/deepseek-ai/deepseek-harness/commit/2530bf8aa3bc3fca2fb3a4e2ade0494e556ab1f2)，`fix(sandbox): address PR #309 review — TOCTOU direction, denial metadata, shared roots, docs`。
- parent：`1dd5757897e1c868fa57a35cadb66276b5a3d0c1`。旧 write/edit 调用 `assertWritable(target)` 后仍把原 target 传给父类；assertWritable 重新 resolve displayPath 得到 fresh，只检查其包含关系而不返回。[父版本写入与检查](https://github.com/deepseek-ai/deepseek-harness/blob/1dd5757897e1c868fa57a35cadb66276b5a3d0c1/packages/fs/fs-sandbox/src/index.ts#L99-L151)

**最小失败反例。** `displayPath` 是 workspace 内路径，但之前 resolve 得到的 `targetKey` 指向 outside（例如当时祖先 symlink 指向外部，后来已切回内部）。新检查看见的是 workspace 内的 fresh path，因此放行；真正写入仍使用旧 outside targetKey。关键不是“没做 canonicalize”，而是“检查和使用的是两个 identity”。

**修复机制。** `assertWritable: Promise<void>` 改为 `checkedTarget: Promise<FsTarget>`；write/edit 必须把返回的 fresh target 交给真实变更方法。当前版本仍保持此形状，并逐根检查 per-call policy 的 writable roots。[修复源码](https://github.com/deepseek-ai/deepseek-harness/blob/2530bf8aa3bc3fca2fb3a4e2ade0494e556ab1f2/packages/fs/fs-sandbox/src/index.ts#L99-L153)、[当前实现](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs-sandbox/src/index.ts#L80-L143)

**测试来源。** 当前 regression 构造 displayPath=inside、targetKey=outside 的 stale target，断言字节只写 inside，outside 文件不存在；另外覆盖向外 symlink、新文件的最深存在祖先、`..`、外部 edit 拒绝。这是确定性身份错配测试，不是声称复现了任意宿主并发竞态。[回归及路径矩阵](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs-sandbox/tests/fs-sandbox.spec.ts#L118-L165)

**代价与残余。** 每次写前再解析、逐根检查，增加 I/O；但仍是普通路径解析后再交给文件操作，未采用可将解析及使用绑定在同一内核对象的 fd/openat2 级机制。最终检查与系统调用之间，恶意宿主进程再次换 symlink 的竞态仍未消除；读取也完全不受此 provider 限制。源码自己把威胁模型限定为可信操作代码处理模型路径。[当前范围声明及真实调用形状](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs-sandbox/src/index.ts#L1-L24)

**可迁移经验：** 授权函数应返回被批准的、后续必须消费的对象，不应只返回 boolean/void，然后让调用方重用另一个对象。

## 案例三：持久 REPL 的执行权限必须和进程生命周期绑定，一次性批准不能污染长寿命环境

### 历史证据与失败反例

- 主修复：[`e3a92c9de51b625142eca63362f81c7db870ce66`](https://github.com/deepseek-ai/deepseek-harness/commit/e3a92c9de51b625142eca63362f81c7db870ce66)，parent `801861b95e2a2656c5b18291ca85ebf5c8fb8f74`。
- parent 的 persistent runtime 直接 `spawn({argv,...})`，没有 `sandbox.confine`；resolve 还会显式拒绝任何 sandboxPolicy。这是当时**声明为 full-host-access 的独立执行模式**，不是此前代码已经承诺沙箱却偶尔漏拦的证明。反例是将 session 的只读/工作区策略误当成覆盖所有执行路径时，持久 Node REPL 中的原生 fs 调用实际上不受它保护。[父版本启动](https://github.com/deepseek-ai/deepseek-harness/blob/801861b95e2a2656c5b18291ca85ebf5c8fb8f74/packages/ptc-runtime/ptc-runtime-node/src/persistent.ts#L157-L164)、[父版本拒绝 policy](https://github.com/deepseek-ai/deepseek-harness/blob/801861b95e2a2656c5b18291ca85ebf5c8fb8f74/packages/ptc-runtime/ptc-runtime-node/src/persistent.ts#L279-L299)

**主修复机制。** retained kernel 固定一份 policy；非 full-access 在 spawn 前 confine；mode/workspaceRoot/sessionId 不匹配则不允许复用。工具层只在当前执行 policy 与 standing mode 相同时传 `stateOwner`，严格更宽的一次性升级没有 owner，因此进入独立临时进程，结束时终止。它既读不到 standing variables，也不能把提升过的对象或变量留给后续普通调用。[主修复源码](https://github.com/deepseek-ai/deepseek-harness/blob/e3a92c9de51b625142eca63362f81c7db870ce66/packages/ptc-runtime/ptc-runtime-node/src/persistent.ts#L169-L179)、[当前 owner 选择](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/ptc.ts#L686-L717)、[当前 policy 固定](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/ptc-runtime/ptc-runtime-node/src/persistent.ts#L330-L359)、[临时进程完成前 cleanup](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/ptc-runtime/ptc-runtime-node/src/persistent.ts#L118-L129)

### 后续确有竞态修复，不能停留在主提交

[`b9863a9e287c84a43ca02c5fe37f960a42786920`](https://github.com/deepseek-ai/deepseek-harness/commit/b9863a9e287c84a43ca02c5fe37f960a42786920)，parent `70d443903c912622629d8b64696cbfc1ef63ce40`，修复“等待旧进程 cleanup 期间，新请求尚未登记，policy change 不能取消它”。旧 run 先 `await processes.wait`，后登记 controller；新 run 先登记 admitted call，再等待，并给两种 Node 执行模式组合 cancellation signal。这样 mode A→B→A 也不会使已经取消的旧调用复活。[当前 run admission](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/ptc-runtime/ptc-runtime-node/src/index.ts#L99-L129)

当前分工是：Session policy setter 同步 append，PolicyProcesses 对已登记且 standing mode 改变的执行启动异步释放，下一次执行等待 invalidated 资源；PTC tool registry 另等完整调用及其 nested tools 的完成。**mode 字段已更新不等于旧进程已经死亡**，代码保证的是取消已发出及后继执行的等待边界。[setter](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-policy/src/session-mode.ts#L44-L54)、[process invalidation 与重试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/ptc-runtime/ptc-runtime-node/src/policy-processes.ts#L23-L77)、[完整调用等待](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/ptc-calls.ts#L21-L61)

**测试来源。** 真 runtime 测试保留 read-only 变量但拒绝写、拒绝 sibling 写、不同 policy 复用必须 release、confine unavailable 不 spawn、pending confine 取消不 spawn；另测试一次性 full-access 看不到 retained，temporary 随后不可见，standing policy 仍只读。Host 测试把早期 cleanup 故意挂起，经过 A→B→A 后断言 waiting call 仍 abort、spawn 不增加。[runtime 测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/ptc-runtime/ptc-runtime-node/tests/persistent-sandbox.spec.ts#L24-L117)、[admission 竞态测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/ptc-runtime/ptc-runtime-node/tests/persistent-host.spec.ts#L97-L175)、[拒批不执行、同 mode 不审批](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/tests/ptc.spec.ts#L2376-L2420)

**代价与残余。** mode change 清空变量并等待终止；一次性批准失去 warm state，需要重建 imports/resources。cleanup 失败可阻塞新程序，不能以继续执行换取可用性。runtime 层接收的是调用方提供的 resolved policy，审批发生在工具层；可信插件若直接调用 runtime 并传 full-access，不能假设 runtime 会再向用户核验一次。既往外部副作用、已写文件不回滚，临时进程隔离也不是事务。原生 Node 仍可读取文件及联网，受到的是所选 OS provider 的文件修改约束。

**可迁移经验：** 一次性授权应创建短寿命 authority domain，而不是临时修改长期进程再“改回去”；撤权观察从 admission 起算，不能等 spawn 后才登记。

## 案例四：Windows 保留 ACL grant 后降为只读，token 仍携带旧 capability SID

### 历史证据

- 修复：[`2dd9af6f4b0b9354c428a3d0822f76068a6d557e`](https://github.com/deepseek-ai/deepseek-harness/commit/2dd9af6f4b0b9354c428a3d0822f76068a6d557e)，parent `e9b1c64a38b4dca04575300ecf1a451ba43b9900`。
- parent 的 read-only token restricting list 为 `[logonSid, Everyone, writeSid]`，workspace-write 时在文件树写入的 ACE 不会随每次 mode change 删除。[父版本 token](https://github.com/deepseek-ai/deepseek-harness/blob/e9b1c64a38b4dca04575300ecf1a451ba43b9900/packages/sandbox/sandbox-windows-acl/src/token.ts#L137-L156)

**最小失败反例。** 同一个 server 先运行 workspace-write，使 workspace 上存在该 SID 的写入 ACE；随后切换 read-only 或只读恢复 session。虽然 UI/策略已变，只读 token 的限制列表仍含 writeSid，第二次访问检查依旧能与旧 ACE 匹配，写入继续成功。

**修复机制。** 不强行在每次 downgrade 递归撤销 ACL，而是从 read-only token 删除 write SID，使残留 ACE 对它失效；再次升权可重用同一 ACE。当前 read-only 仍只有 logon SID 和 Everyone，workspace-write 才携带 workspace/temp capability SID。[当前 token 构造](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-windows-acl/src/token.ts#L181-L242)

**测试来源。** real-token 测试先 materialize grant，不撤销它，启动 read-only 断言 DOWNGRADE-WRITE denied 且文件不存在；随后 workspace-write 用同一 grant 写成功。这比只检查 token 数组强，但仅在 Windows/pwsh 条件满足时运行。[当前 mode-downgrade regression](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-windows-acl/tests/runner.spec.ts#L329-L372)

**代价、后续与残余。** 该设计保留 host ACL 变更，减少反复递归传播成本，却依赖精确的 capability SID 生命周期与 token 构造。后续 [`441927c5268e1abd2be024d3b5bb69e3869b6f06`](https://github.com/deepseek-ai/deepseek-harness/commit/441927c5268e1abd2be024d3b5bb69e3869b6f06)（parent `9d10a1888b0196a68baf84686ae754460c51b6b7`）又去掉 workspace-write token 中的 Authenticated Users，避免宿主 C:\\ 根目录的环境 ACL 授予越界建树权限；代价是 WMI/CIM 在 confined modes 不可用。注意不能将旧提交的“full/strict-zero”措辞沿用到今天：当前 provider 固定报告 windows-acl 为 `partial`。[实际 enforcement 标记](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-local/src/index.ts#L178-L188)

尤其有一个**承认残余的正向测试**：workspace 内 hard link 和外部路径指向同一 NTFS 文件对象，给 workspace alias 传播 ACL 后，子进程修改 alias，外部文件内容也变化；测试预期就是 `mutated`。这是对象级 ACL 无法严格表达纯路径授权的直接证据，不能写成“workspace 外绝不受影响”。读权限、网络及宿主进程可见性也不由该写限制提供。[hard-link 残余测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-windows-acl/tests/runner.spec.ts#L617-L637)、[读取 secret fixture 被明确允许](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-windows-acl/tests/runner.spec.ts#L80-L137)

**可迁移经验：** 撤权不只改 policy 值，还要检查“持久化 grant × 新 token”组合；操作系统按对象授权时，应用层不能承诺更强的路径不干扰性质。

## 案例五：只读 mount profile 没有隔离 PID namespace，procfs magic link 成为旁路

### 历史证据

- 修复：[`82db1515fbbf3c161a62e6a989d4e19fca6dde85`](https://github.com/deepseek-ai/deepseek-harness/commit/82db1515fbbf3c161a62e6a989d4e19fca6dde85)，parent `141eb6fef83422698aef7a981029e843e8161534`。
- parent 的 bubblewrap profile 有 `--ro-bind / /` 和 `--proc /proc`，但没有 `--unshare-pid`。[父版本 profile](https://github.com/deepseek-ai/deepseek-harness/blob/141eb6fef83422698aef7a981029e843e8161534/packages/sandbox/sandbox-local/src/profiles.ts#L16-L22)

**失败反例。** 文件树看似只读，但共享 PID namespace 仍能看见宿主进程；对权限允许访问的同用户宿主进程，`/proc/<pid>/root` 这类 magic link 可指向宿主的 mount view，而非子进程的只读 view。代码差异证明缺少 PID 隔离；利用是否成立还依赖 procfs/ptrace 权限，不能说对任意 Linux 主机都无条件可逃逸。

**修复机制。** profile 在挂 `/proc` 前加入 `--unshare-pid`，子进程看到的是自己的 PID namespace，宿主进程 root 不再成为可达的外部 mount 入口。当前同一行仍保留此参数。[当前 profile](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-local/src/profiles.ts#L16-L22)

**测试来源及强弱。** real-bwrap 测试同时比较 host/child `/proc/self/ns/pid` 的 namespace identity，并检查经 `/proc/1/root` 写外部路径失败；还保证子进程内的 sleep/kill/wait 正常。作者明确指出单独的 `/proc/1/root` 写失败**不足以捕获回归**：共享 namespace 下 host PID1 常为 root，原本就会拒绝；真正能杀死丢掉 `--unshare-pid` 变异的是 namespace identity 比较。测试在 bwrap/user namespace 不可用时 skip，本审计未运行。[当前测试与 skip 条件](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-local/tests/bwrap.e2e.ts#L12-L21)、[namespace、magic-link 和进程管理测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-local/tests/bwrap.e2e.ts#L81-L116)

**代价与残余。** 宿主 PID 不再可见，需要验证子树信号与回收；依赖可用的 namespace/bwrap。provider 的本地 Linux 链可以选择 Landlock，所以 bwrap 修复不能自动当作所有平台共用的 PID 隔离保证。当前 Linux/macOS profiles 仍允许从 `/` 读取，Seatbelt 是 allow-default 加 deny-file-write，bwrap 未设置 network namespace；“full enforcement”仅对应声明的文件效果，不是 secret、网络、用户身份的全隔离。无可用 runner 时会抛 SandboxUnavailable，不直接重试无沙箱；但 operator 配置的 runnerCommand 是未经 probe 的 full 声明，仍属于可信部署配置。[其他 profile](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-local/src/profiles.ts#L25-L57)、[runner override 与 fail-closed 选择](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-local/src/index.ts#L313-L342)、[无可用 runner 拒绝](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sandbox/sandbox-local/src/index.ts#L497-L520)

**可迁移经验：** 文件访问经由多个命名空间和内核对象路径；测试应验证实际隔离原语，避免一个在修复前也会失败的“攻击样本”造成虚假安全感。

## 凭据隔离：能从源码支持什么，不能支持什么

- 通用 subprocess 环境清洗按变量**名称启发式**删除 `/KEY|PASSWORD|SECRET|TOKEN/i` 及大小写不敏感的 `DSH_*`；显式 env 覆盖在 scrub 后合并，所以是防“隐式继承”，不是凭据不可访问能力。无匹配名的秘密、普通 proxy URL 中的认证信息不由这个 regex 普遍覆盖。[清洗实现](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subprocess/subprocess/src/index.ts#L40-L79)、[显式覆盖](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subprocess/subprocess-local/src/spawn.ts#L36-L53)
- Node PTC 更强：启动时对绝大多数父环境变量下发 undefined tombstone，只保留启动必要字段；子进程清除非启动字段后把程序可见 `process.env` 替换为空的 null-prototype 对象。真实 runtime 测试既检查模型环境为空，也检查 nested Node 只保留 PATH/PATHEXT/SYSTEMROOT/WINDIR/TEMP/TMP 等启动项。[启动清洗](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/ptc-runtime/ptc-runtime-node/src/persistent.ts#L185-L196)、[程序环境实现](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/ptc-runtime/ptc-runtime-node/src/environment.ts#L3-L14)、[runtime 测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/ptc-runtime/ptc-runtime-node/tests/runtime.spec.ts#L42-L65)
- 上述机制均不能推出“文件中的凭据对 agent 不可读”。profiles 对 `/` 的读取开放，Windows 测试甚至以 SECRET-READ OK 验证读边界。若希望隔离 credential store，必须另行提供最小可读文件系统/独立身份或专门 secret broker；本次证据不支持把现有 scope、approval 或 file-write sandbox 当成这一保证。

## 给架构评审的简短归纳

这些 case 的共同点是**授权必须消费精确身份和生命周期**：审批问题对象、fresh 文件 target、retained kernel policy、Windows token 的 SID 集合、PID namespace。当前代码在这些面上已有可定位的执行检查和回归，但其安全模型仍以可信同进程插件、特定 OS 的文件修改限制为基础。应分别记录审批结果、执行 gate、进程/文件 enforcement 和持久化审计的保证，避免把任何单一层的“fail-closed”扩写成全系统保密、隔离或事务保证。
