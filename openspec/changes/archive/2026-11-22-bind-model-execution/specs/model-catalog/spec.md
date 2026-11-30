## MODIFIED Requirements

### Requirement: 目录身份与 wire model 分离

目录项 SHALL 可声明 wireModelId，省略时使用目录 modelId。实际传输 SHALL 使用锁定 wireModelId；模型选择、当前授权和统计 SHALL 使用选中的完整 provider/model key。响应中的模型名或别名 MUST NOT 覆盖该身份。

#### Scenario: 两个目录项发送相同 wire model
- **WHEN** a/analysis 和 b/analysis 都发送 same-wire-model，响应也返回该 wire 名
- **THEN** 调用仍分别属于 a/analysis 和 b/analysis，不建立 same-wire-model 统计组，也不合并两者权限

#### Scenario: 同一 Provider 内两个目录项共用 wire 名
- **WHEN** 已选中的目录项与同一 Provider 内的另一目录项有相同 wireModelId 和不同流上限
- **THEN** 使用选中目录项的窗口和 `streamByteLimit`，声明次序不影响结果

### Requirement: 请求出生时固定模型身份

每个模型请求 SHALL 在派发前固定 selected model key 及原配置的可比对身份，覆盖 generation、workflow 直接请求、调查、摘要与内部问答。授权、凭证引用、接入配置和流上限 SHALL 均来自该 key 的同一次目录解析。模型响应及 wire model 名不参与目录反查。attempt 继续按原 requestRef 与 attempt 序号定位。重试和恢复 SHALL 沿用原 key 与配置；当前目录缺项或绑定漂移时，在凭证解析和派发前以 `implementation-incompatible` 阻止续行。凭证值仍由本次 attempt 解析，允许同一引用轮换。获准的历史查询仍可显示原身份。

#### Scenario: 选择另一个已绑定 Provider 的模型
- **WHEN** 会话采纳了宿主允许的 `b/model`，执行位置的默认模型属于 `a`
- **THEN** 本轮使用 b 的凭证引用和接入配置，只向 b 派发；b 的当前执行授权不可用或拒绝时零发送

#### Scenario: 相同 key 改变 wire 映射
- **WHEN** 原请求已准备，部署将同一完整 key 的 wireModelId、协议、地址或凭证引用改为不同值
- **THEN** 原执行不默默采用新配置，恢复核对原快照；历史记录仍保留原 key 与归属

#### Scenario: 相同模型连续调用或重试
- **WHEN** 多个请求选择相同完整 key，其中一个请求重发
- **THEN** 各 requestRef 与 attempt 仍独立保存，不因模型 key 相同去重实际调用；重复读取同一已提交结果不新增 attempt

#### Scenario: 当前目录删除旧模型
- **WHEN** 原执行模块或模型目录已不可用，但读取者仍有权限
- **THEN** 原调用和用量按保存的身份查询，不解析当前默认模型、不发请求、不为补身份修改日志
