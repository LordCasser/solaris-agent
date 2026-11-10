## 1. Implementation

- [x] 1.1 Assemble hourly and daily channels with the existing Loop runtime.
- [x] 1.2 Implement policy/market collection, immutable snapshots and validated publication.
- [x] 1.3 Preserve cumulative history and evaluate seven-day forecasts without rewriting them.
- [x] 1.4 Add authenticated read API, web page, explicit offline demo and deployment configuration.

## 2. Verification

- [x] 2.1 Test restore/idempotency, source failure, citation rejection, API boundaries and calibration rules.
- [x] 2.2 Complete full regression, container and browser checks (178 tests; Node 24 image; desktop/mobile, light/dark, archive navigation and logout race).
- [x] 2.3 Validate real model, search coverage and market entitlements with deployment credentials (local Docker: hourly and daily reports published; 10 quotes usable, 3 FMP subscription gaps explicit; restart preserves reports and schedules).

## 3. SDK 包消费（2026-10-26）

- [x] 3.1 金融宿主改为 `solaris-agent` 公开包导入，依赖和锁文件固定标准 tarball，保持初始 `0.1.0`；通过公开分页查询替代内部目录枚举。
- [x] 3.2 移除金融测试对 SDK 工具映射的依赖，实现摘要包含实际 SDK 文件，容器安装本地包并仅携带金融产物。
- [x] 3.3 本轮全量回归 265 项、独立生产依赖消费者 104 项通过；覆盖超过 200 个旧 session 的分页退役、包文件变化后的摘要变化，以及没有仓库核心源码时的金融执行。类型检查通过，具体范围见 `docs/macro-observatory.md`。
- [x] 3.4 完成最终对抗性代码审查，无待修复发现；OpenSpec strict 7 项、113 篇 Markdown 的 436 个本地文件链接及围栏、`git diff --check` 通过。本轮不改变线上部署或正式数据。

## 4. 独立更新的整体趋势（2026-10-26）

- [x] 4.1 认证latest API单独投影最新非空交易快照；无新简报时仍可刷新行情，历史报告不变。
- [x] 4.2 主页保留简报聚焦图，新增固定股市、黄金/商品、美元方向汇率比较；同基日归一、保留各序列真实更新日期、标明来源和观测时间。
- [x] 4.3 全量274项、独立包113项、远端镜像及响应式/明暗主题浏览器验证通过；覆盖慢指标、缺值、共同基日、倒数汇率、快照不变和历史隔离。
- [x] 4.4 在断网副本识别旧Runtime日志与新SDK校验不兼容，采用完整留存旧日志、新SDK调度接管原业务数据库的部署交接；原报告/预测/每日校准逐条核对不变。
- [x] 4.5 真实运行复现并修复SDK整流512KiB截断回归；通用修复独立提交、标准npm包接入，main未修改。SDK186项、金融全量275项与独立包114项通过，维持131072输出token配置。
- [x] 4.6 ori5新版真实每日校准于16:42成功归档，537字摘要、3张有效图；小时轮正常跳过无实质变化。最终无发布错误，旧记录逐项哈希不变；历史10:45真实引用纠偏一次后成功归档已直接复核。
