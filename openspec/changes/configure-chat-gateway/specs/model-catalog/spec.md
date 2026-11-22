## ADDED Requirements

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
