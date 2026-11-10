# 2026-10-31 SDK 同步与应用迁移

金融分支同步main `cd49e18`。根目录恢复为三语言SDK monorepo；金融应用、Web、测试、依赖、Docker/Compose、部署文档和业务OpenSpec完整放到 `examples/macro-observatory/`。主工作区main不修改。示例没有从仓库SDK源码做相对导入，消费标准npm tarball，并在只有生产依赖的临时目录验证。

本次公开API升级包括Provider模型目录、每channel实现摘要、registeredTools、按operation授权，以及investigation通过end工具提交结构化candidate。示例保留应用环境变量命名并映射新Provider配置；最多首稿加两次纠偏的共享模型/工具预算按三个完整investigation计算。模型配置维持100万上下文、131072最大输出。金融业务校验、休市/quiet规则、不可变归档与每日评分不变。

主分支中512KiB整流限制会复现之前已确认的真实每日校准失败。本金融分支保留通用SSE预算修复：单帧、累计有效内容、整流传输分别计数；源码构建后标准npm pack，不直接重写分发产物。该修复在TypeScript协议实现内，不引入金融业务到SDK；跨语言协议预算审计留作独立核心工作，不在这次应用迁移中扩展。

本轮没有部署ori5、读取线上业务数据或执行新的收费模型任务。旧SDK内部日志不能假定兼容；后续部署先做离线备份与日志交接，沿用原应用数据库和既有Compose数据卷，不能以空数据库替代历史。已保存的.env移至example目录并保持0600，不进入Git。

AI组件的独立评估见 [AI Elements UX](ai-elements-ux.md)。本轮仅评估，未引入整套AI界面依赖或改变工作台交互。

SDK本地验收为392项测试与类型检查；分发包SHA-256为 `d137d9a3c4ad57956812404eb4ad6095439a09d1285a67f6f6276e17f23d0e34`。该包由当前分支SDK源码标准构建，来源与刷新步骤见 [vendor说明](../vendor/README.md)。

金融示例验收：`check`通过，115项测试通过，`test:package`通过。

## ori5 部署验收（后续部署请求）

2026-10-31已部署金融提交 `57929a1`，Compose工作目录为 `/home/lordcasser/services/solaris-macro/examples/macro-observatory`，继续使用项目 `solaris-macro`、卷 `solaris-macro_macro-data` 和原知识库。模型仍是GLM-5.3-Flash，100万上下文、131072输出。远端镜像115项测试通过；容器healthy，API认证正确，知识库113篇，1440/375像素页面无脚本错误或横向溢出，简报聚焦与三组整体趋势正常。

停机确认任务空闲后完整备份到 `~/services/solaris-macro-state/data-before-example-sdk-20261031.tar.gz`（0600）。在断网副本中验证新SDK可启动并读取原业务库，再将旧Runtime原样留存于 `/data/runtime-before-sdk-20261031`；新SDK使用新Runtime，业务数据库沿用。升级前45份报告、181份快照、124项预测、14份每日校准、9条留档正文及评分/去重标记逐条哈希未变。基线及比对结果位于同目录的 `example-20261031-before.json`、`example-20261031-verification.json`。

首轮真实小时及每日任务结束，但未取得证据快照，业务校验以 `missing-evidence-snapshot` 拒绝归档，原有效简报未覆盖。只读诊断发现macro_snapshot失败；对Tavily一次最小请求返回HTTP432，明确提示已触达计划用量上限。当前处于周末休市，监测依赖新闻源，因此没有以空证据发布预测或简报。部署验收不宣称本轮取证成功；需在Tavily控制台恢复额度。服务仍按原周期调度。若更换Key，应更新新部署目录 `.env` 的 `TAVILY_API_KEY` 后重新创建服务，而非只改旧根目录的.env。

本轮仅部署与诊断，没有更改金融分析规则或核心SDK。后续可独立改善数据源故障到页面的错误投影，避免只显示缺快照；不在本轮追加新的重试层或扩大改动范围。

后续已将检索替换为DeepSeek Search，解除对Tavily额度的依赖；当前配置与验收见 [应用运行文档](macro-observatory.md) 的“切换DeepSeek Search”记录。上文Tavily432是替换前的部署诊断。
