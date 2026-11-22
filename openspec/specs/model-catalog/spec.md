# model-catalog Specification

## Purpose
定义唯一 provider/model 目录身份、wire 映射、当前授权及冻结请求。

共同 Schema：`model-catalog@0.2.0`。当前增量见 [Chat 网关接入](../../changes/configure-chat-gateway/proposal.md)。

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

### Requirement: Chat Completions 网关配置

宿主 Provider 声明 MAY 包含 `endpoint: {url?, query?, headers?}`。`baseUrl` 与 `endpoint.url` 必须恰好出现一个。`baseUrl` 按既有规则附加 `chat/completions`，`endpoint.url` 直接作为 POST 目标，其路径不附加后缀。两种 URL 都适用上述 URL 校验，均不接受用户信息、内联 query 或片段。地址选择缺失、冲突或地址非法 SHALL 返回 `invalid-provider-url`。

`endpoint.query` 与 `endpoint.headers` 为可选字符串键值对象。query 键非空，键值按 UTF-8 编码为查询参数，不用文本拼接。header 名须为 HTTP field name，使用 ASCII 大小写无关的唯一键。header 值须为非空可打印 ASCII 且无首尾空格。`authorization`、`x-api-key`、所选 `auth.header`、`content-type`、`accept`、`host`、`content-length`、`transfer-encoding`、`connection`、`proxy-connection`、`proxy-authorization`、`keep-alive`、`te`、`trailer`、`upgrade`、`expect` 由认证、协议或 HTTP 传输拥有，不能出现在 `endpoint.headers`。非法形状、重复 header 或冲突 SHALL 在装配时返回 `invalid-endpoint`。静态 query 与 headers 只放非秘密部署数据。

`auth.header` MAY 在 `scheme: "x-api-key"` 下指定合法的自定义 header 名，复用该 Provider 的 `credentialRef`，将每次解析出的原值写入此头。它不得使用上述协议或 HTTP 传输保留的名字、`authorization`、`cookie` 或 `set-cookie`。`x-api-key` 可显式指定，效果等同省略。其他认证组合或非法名称 SHALL 返回 `invalid-auth`。组装后的凭证仅供本次发送，应用输入不能覆盖以上选项。单次发送、取消及重定向规则沿用已有协议行为。

#### Scenario: 精确 URL、查询与租户头
- **WHEN** 宿主选择 `endpoint.url`，在 `endpoint.query` 声明 `api-version`，在 `endpoint.headers` 声明普通网关头，且使用 `auth.header: "api-key"`
- **THEN** 假网关收到一个 POST，路径等于精确目标，query 解码为声明键值，鉴权只使用配置的 `api-key`，模型及采样限制仍由目录和原请求决定。

#### Scenario: 不合法或冲突的网关声明
- **WHEN** 地址声明冲突，普通 header 与认证字段仅大小写不同，或 header 值含换行
- **THEN** 装配以该字段的结构化错误拒绝，未创建会话且无网络行为。

### Requirement: 自定义网关绑定的恢复

使用精确地址、有效 query、额外静态 header 或自定义认证头的通道绑定 SHALL 固定对应 Provider 的有效地址、query、header、认证方案与凭证引用、协议类型和输出上限字段。范围包括主模型、命名配置及委派目标使用的网关。有效网关配置发生变化时，现有通道绑定按 session-service 阻止恢复派发，历史查询和既有通用取消仍可用。相同引用返回的新密钥值不属于配置变化。空对象和显式默认认证头不改变绑定。

#### Scenario: 重启后改变自定义网关
- **WHEN** 存在使用自定义网关的未完成工作，重启时改变该网关的原地址、静态 header、query 或凭证引用
- **THEN** 打开与历史读取不产生模型调用；显式恢复拒绝派发，沿现有 `implementation-incompatible` 路径处理。

#### Scenario: 同一认证引用轮换值
- **WHEN** 对应网关配置保持原样，同一 `credentialRef` 按当前主体解析出新值
- **THEN** 可恢复的工作沿原接入配置派发，使用新凭证值，并继续检查当前授权、停止和期限。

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
