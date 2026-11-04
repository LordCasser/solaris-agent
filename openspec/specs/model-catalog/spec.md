# model-catalog Specification

## Purpose
定义唯一 provider/model 目录身份、wire 映射、当前授权及冻结请求。

共同 Schema：`model-catalog@0.1.0`。

## Requirements

### Requirement: 精确 provider/model 身份

服务 SHALL 使用 `providerId/modelId` 作为模型目录的唯一选择身份。providerId 和 modelId 均非空，providerId 不得含 `/`，第一个 `/` 后的全部原值为 modelId。查找 SHALL 精确匹配，保留大小写和后续 `/`，不得按显示名、裸模型名、默认 provider、大小写折叠或 URI 解码回退。重复 provider 或完整目录 key SHALL 在装配时拒绝。

#### Scenario: 不同 provider 有同名模型
- **WHEN** provider-a/analysis 与 provider-b/analysis 同时注册
- **THEN** 两者独立选择、授权和统计，analysis 不能作为无歧义替代名

#### Scenario: 模型名包含路径
- **WHEN** 注册 gateway/org/model-v1 并以该完整 key 选择
- **THEN** providerId 为 gateway，modelId 为 org/model-v1，不能丢弃后续斜线或改成另一个模型

#### Scenario: 大小写、别名或目录冲突
- **WHEN** 请求的完整 key 与已登记值不匹配，或部署重复注册同一完整 key
- **THEN** 明确拒绝，不选默认模型、不覆盖已有条目、不在运行时寻找近似项

### Requirement: Provider 承担唯一接入配置

provider SHALL 承担已注册接入的协议、地址、BYOK 凭证引用和模型能力配置，取代当前 endpoint 的同等配置职责。服务 MUST NOT 为本增量维护并行的 endpoint/provider 两份可变目录。协议与认证继续分离，provider 名称不决定 wire 协议或默认凭证，不接受业务正文改变接入配置。

#### Scenario: 代理 provider 使用通用协议
- **WHEN** 部署注册自命名 provider 并显式配置受支持协议与地址
- **THEN** 按该配置派发，不根据名称猜厂商、添加路径或启用认证回退

### Requirement: baseUrl 声明期基本有效性

> 来源:收缩(2026-11-03 用户裁定:内部服务配置面无攻击面,字符级取值集不作共同合同)。

服务 SHALL 在声明期拒绝非字符串、不可解析或协议非 http/https 的 baseUrl,以 `invalid-provider-url` 结构化拒绝,不把地址解析失败漏到运行期成为裸异常。字符级取值细节(空白、零宽、转义、authority 形态等)由各语言实现自行决定,不属于共同契约,也不作为跨语言验收项。

#### Scenario: 不可解析的地址在装配期被拒
- **WHEN** provider 声明的 baseUrl 无法解析为 http(s) 地址
- **THEN** 装配以 `invalid-provider-url` 拒绝,不创建数据目录、不发起网络行为

### Requirement: 目录身份与 wire model 分离

目录项 SHALL 可声明 wireModelId，省略时使用目录 modelId。实际传输 SHALL 使用锁定 wireModelId；模型选择、当前授权和统计 SHALL 使用选中的完整 provider/model key。响应中的模型名或别名 MUST NOT 覆盖该身份。

#### Scenario: 两个目录项发送相同 wire model
- **WHEN** a/analysis 和 b/analysis 都发送 same-wire-model，响应也返回该 wire 名
- **THEN** 调用仍分别属于 a/analysis 和 b/analysis，不建立 same-wire-model 统计组，也不合并两者权限

### Requirement: 请求出生时固定模型身份

每个模型请求 SHALL 在派发前固定 selected model key 及原配置引用，覆盖 generation、workflow 直接请求、调查和摘要。attempt 继续按原 requestRef 与 attempt 序号定位，不以模型身份替代执行实例身份。重试和恢复 SHALL 沿用原 key 与配置，当前目录缺项或内容不匹配时按既有恢复规则阻塞，不重新路由；获准的历史查询仍可显示原身份。

#### Scenario: 相同 key 改变 wire 映射
- **WHEN** 原请求已准备，部署将同一完整 key 的 wireModelId、协议、地址或凭证引用改为不同值
- **THEN** 原执行不默默采用新配置，恢复核对原快照；历史记录仍保留原 key 与归属

#### Scenario: 相同模型连续调用或重试
- **WHEN** 多个请求选择相同完整 key，其中一个请求重发
- **THEN** 各 requestRef 与 attempt 仍独立保存，不因模型 key 相同去重实际调用；重复读取同一已提交结果不新增 attempt

#### Scenario: 当前目录删除旧模型
- **WHEN** 原执行模块或模型目录已不可用，但读取者仍有权限
- **THEN** 原调用和用量按保存的身份查询，不解析当前默认模型、不发请求、不为补身份修改日志
