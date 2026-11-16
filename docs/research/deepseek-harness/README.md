# DeepSeek Harness：从提交、故障修复和回撤理解架构取舍

研究日期：2026-10-15。固定仓库：[deepseek-ai/deepseek-harness](https://github.com/deepseek-ai/deepseek-harness/tree/571902028a75c64c1d767f4ae5fd099485f0ddf0)，HEAD `571902028a75c64c1d767f4ae5fd099485f0ddf0`，package 版本 `0.2.1-alpha.3`。

这里记录的是其他项目的实现事实、问题演进和可借鉴亮点，**不构成 Solaris 的需求、推荐组织方案或实施路线**。

## 阅读导航

- 系统阅读先看[从 Web 输入到最终输出](input-to-completion.md)：由真实组件和 remote command 开始，沿完整执行与 UI 回流链追踪。
- 插件的实际启动/注册/卸载接线见 [Cordis 应用执行链](../cordis/application-execution-chain.md)。
- 建议先读 2026-10-16 补充的[请求执行链与控制边界](runtime-mechanisms.md)：把 turn/step/attempt、权限、压缩、子任务、ACP 串成同一条现态调用链，再按下面专题追踪历史问题。
- 特别注意：自动压缩在 pre-step/retry 上被 await，不等于同一个 Agent 在前台继续生成时的后台压缩。

| 专题 | 主要分析对象 |
|---|---|
| [现态运行链与控制边界](runtime-mechanisms.md) | 状态 owner、persona/preset、请求准入、计量/压缩时序、内部消息与 ACP server/client 能力差异 |
| [Cordis 生命周期与热更新](cordis-lifecycle-and-reload.md) | DI元数据、effect归属、注册重入、配置求值、事务化回退、HMR、provider与consumer清理 |
| [上下文计量与压缩](context-and-compaction.md) | 预算、usage锚点、工具配对、摘要收敛、部分持久提交、并发压缩、恢复锁、图片offload、UI计量 |
| [提示词组装与缓存](prompt-assembly-and-cache.md) | 事实owner、模板/字面文本、请求准入时刷新、历史system兼容 |
| [权限与Subagent](authority-and-subagents.md) | 子会话与任务、权限继承、协作、跨provider差异 |
| [审批与沙箱](approval-and-sandbox.md) | 审批身份、路径TOCTOU、PTC、Windows ACL、Linux bwrap、凭据边界 |
| [核心运行与持久化](core-runtime-and-persistence.md) | provider/wire、stream settle、取消/超时、工具结果闭合、日志迁移、事件投影、后台jobs |
| [历史范围与检索口径](history-scope.json) | 固定head、根提交、可达数量、子系统路径检索范围 |
| [引用提交索引](referenced-commits.json) | 文档实际引用的提交、标题、时间、HEAD祖先关系 |

另有独立的[软件工程与代码组织对照](../../comparisons/software-engineering/README.md)：真实模块树、接口公开形式与短代码片段。它与这里的故障演进分析互补。

## 一、不能用几个口号概括的结论

### 1. “一切插件化”并不意味着“一切可回滚”

- DSH曾实现过广义Loader事务更新，随后撤销。
- 现态的parse/schema拦截、特定应用层补偿、模块HMR局部恢复与任意activation副作用的回滚，是不同层次的承诺。
- 看到一个rollback函数不能外推全树事务。详见Cordis专题C6及reload承诺表。

### 2. 清理最终结束，不代表清理过程中依赖一直可用

- 同级disposer并发启动时，一个provider仍在等待consumer，而另一个资源closer可能已经关闭底层句柄。
- DSH vendored Cordis与本次对照的当前上游Cordis实现不相同；已知清理审计提案不是已落地的全面修复。详见C14，及上游/内置版本对照。

### 3. 上下文至少存在三种不同口径

- 实际接纳请求的输入、用于压缩决策的预算、为UI快速呈现而维护的有界投影，不能当作同一个数字。
- usage锚过早、没扣输出reserve、忽略图片口径，都可能让“显示未满”与“provider已拒绝”同时成立。详见上下文专题1—3、11。

### 4. 压缩是日志与重试协议，不只是生成一段summary

- 工具结果裁剪、摘要、图片offload可能在不同提交点生效。
- 摘要失败不一定代表没有获得可用空间；取消发生在持久提交前后也有不同后果。
- 需要明确什么已成为历史事实、什么还可以不接纳，以及重试是否有进展证据。详见上下文专题4—10。

### 5. 插件描述、运行事实与授权决定具有不同的采样时点

- Prompt assembly选择工具与指导，request admission刷新某些事实，真正执行时权限还可能重新检查。
- 不可用“这一轮snapshot已冻结”推断后续所有安全政策已冻结。详见提示词P-03和权限专题。

### 6. 同名子Agent接口未必有相同权限与生命周期

- in-process、外部CLI、SDK、ACP的配置与终止语义需要分别证明。
- approval='never'、continuable child、一次work item的完成，也不能仅按名字理解。
- 内部部署策略不是跨provider通用capability证明。详见权限与Subagent专题。

### 7. 协议适配应尽量不破坏原始历史

- 有真实修复先清理空文本，随后补救为只在目标wire编码层处理，保留provider reasoning/signature等历史数据。
- 工具调用则必须闭合为对应结果，即使executor在真正执行前失败；“未执行”与“结果未知”不能随意合并。详见核心运行专题。

### 8. 修复可被撤销；提交可达不等于保证仍存在

- 本研究同时检查引入、后续修复、revert和HEAD现态。
- 一个过往fix标题、甚至对应的历史测试，不足以证明现版行为。
- 各专题对明确回撤的事务Loader、effect ownership、后台shutdown registry，以及仍为proposal的清理策略单列说明。

## 二、研究方法与覆盖边界

1. 取得完整可达Git历史，而非只读shallow HEAD。共22,273个可达commit：13,664个非merge，first-parent主线2,158个。根提交日期为2026-06-10，固定HEAD提交时间为2026-10-14。
2. 沿子系统路径、符号、bug关键字与上游公开决策文档发现候选；对重点案例读取父提交diff、HEAD实现及回归断言。
3. 将作者明确写出的理由、代码能直接证明的行为、研究者推论分开。历史决策文档在HEAD可能被后续更新；理解当时决定时回看对应commit版本。
4. 对关键引用确认是否为固定HEAD祖先，同时继续检查后续是否revert或被替代。
5. 这里的“测试证据”表示已读到真实测试及断言，**本轮没有执行上游测试、重新复现安全缺陷或运行性能实验**。文档引用的实验数据归属于其原始提交/公开报告，不是本轮实测。

- 这不是对22,273个commit逐个完整diff审阅，也不是全部安全漏洞审计。
- “所有角度”落实为Agent核心子系统的覆盖地图与高价值问题链，不声称所有实现路径都已穷尽。

## 三、材料如何复核

- 固定HEAD的blob链接用于现态；commit链接用于该次变化。
- 同一问题跨多个提交时按因果顺序叙述，不强按提交日期把并行分支误排成线性开发史。
- 上游公开仓库自带的架构/事故文档会被引用；它们是研究对象的公开材料，不是本项目已经采用的设计。
- 完整源码位置、函数、回归文件与残余风险见各专题。无法获得原始对象的历史SHA会明确说明，不用commit message中的引用假装已看过diff。

可复核Git命令示例：

```sh
git rev-list --count 571902028a75c64c1d767f4ae5fd099485f0ddf0
git log 571902028a75c64c1d767f4ae5fd099485f0ddf0 -- <subsystem-path>
git show <commit> -- <implementation-or-test-path>
git merge-base --is-ancestor <commit> 571902028a75c64c1d767f4ae5fd099485f0ddf0
```
