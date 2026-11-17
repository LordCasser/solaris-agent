## ADDED Requirements

### Requirement: 独立 SDK 包消费
金融宿主 SHALL 通过安装的 `solaris-agent` 包公开入口装配 channel、工具与服务；源码相对导入及内部运行状态 SHALL 不成为金融应用的依赖。实现摘要 SHALL 覆盖应用产物、实际安装的 SDK 运行文件与锁文件。SDK 产物 SHALL 来自 registry 或经核验的本地分发包；本地包不得冒充 registry 发布，包版本与校验记录 SHALL 明确。

#### Scenario: 只有金融产物与生产依赖
- **WHEN** 独立目录只包含金融编译产物、静态页面及安装的生产依赖，没有仓库核心源码
- **THEN** 金融流程、关闭重开及历史结果投影正常工作，实际 SDK 字节改变会改变实现摘要

#### Scenario: 历史计划超过单页
- **WHEN** 旧部署积累的 session 超过公开列表的一页
- **THEN** 宿主按当前 principal 分页读取全部旧计划，导入已完成结果并停止旧计划，不因只处理第一页而遗漏

### Requirement: Autonomous recurring investigation
The host SHALL start one hourly investigation loop and one daily calibration loop without a browser, reuse the Solaris scheduler, and resume the same sessions after restart.

#### Scenario: Restart with unchanged configuration
- **WHEN** the process restarts with the same implementation and configuration
- **THEN** it resumes the existing pair without duplicate accepted rounds or published reports

### Requirement: Evidence-bound publication
The system SHALL retain immutable evidence snapshots and validate report citations and forecast baselines before publication.

#### Scenario: Fabricated citation
- **WHEN** a structurally valid model report refers to a source absent from its snapshot
- **THEN** publication is rejected and an observable error is returned

#### Scenario: Provider outage
- **WHEN** all evidence providers fail
- **THEN** the round fails without fabricated evidence and the next eligible interval remains scheduled

### Requirement: Historical analysis and calibration
The system SHALL provide cumulative memory and recent brief summaries, preserve full reports, and evaluate original seven-day predictions without changing thresholds or baselines.

#### Scenario: Observation unavailable
- **WHEN** a prediction has no comparable observation in its post-maturity window
- **THEN** it is marked unavailable instead of assigned a fabricated score

#### Scenario: Settled prediction
- **WHEN** a later calibration encounters an already settled prediction
- **THEN** its recorded verdict remains unchanged

### Requirement: Read-only web presentation
The service SHALL display reports, provenance, market timestamps, gaps, and task state through an authenticated read-only API and responsive page.

#### Scenario: Missing bearer credential
- **WHEN** an unauthenticated client reads the live report API
- **THEN** it receives HTTP 401 and no report content

#### Scenario: Explicit demonstration
- **WHEN** offline demo mode is selected
- **THEN** the page labels fictional data and no live model or scheduled investigation runs

### Requirement: Separate report analysis from current market trends
The home page SHALL show the latest valid brief with its immutable evidence-bound charts and a separate stable set of market trend comparisons from the latest collected nonempty trading snapshot.

#### Scenario: A quiet round collects newer prices
- **WHEN** a round saves newer market data but does not publish a brief
- **THEN** overall trends and reference quotes update while the displayed brief and its saved focus charts remain unchanged

#### Scenario: One provider updates less frequently
- **WHEN** comparable series share a base date but their last observation dates differ
- **THEN** normalized overall trends retain each series' real observations after that base, disclose individual timestamps, and neither truncate faster series nor fill missing values

#### Scenario: Historical report review
- **WHEN** the reader opens an archived report
- **THEN** its charts and reference quotes use that report's snapshot without current overall trends
