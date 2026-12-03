# model-catalog Delta Specification

共同 Schema：`model-catalog@0.6.0`（原 `0.5.0`）。

## MODIFIED Requirements

### Requirement: Provider 承担唯一接入配置

provider SHALL 承担已注册接入的协议、地址、BYOK 凭证引用和模型能力配置，取代当前 endpoint 的同等配置职责。服务 MUST NOT 为本增量维护并行的 endpoint/provider 两份可变目录。协议与认证继续分离，provider 名称不决定 wire 协议或默认凭证，不接受业务正文改变接入配置。

单逻辑 Provider（唯一 `providerId`）MAY 在保持顶层 `auth` 与 `baseUrl` XOR `endpoint.url` 作为默认接入配置的前提下，于 `models[]` 中为任意单个模型声明可选覆写字段，以原生承载多协议网关/路由器而无需拆分合成 Provider ID：
- **允许的模型级可选覆写键（严格 camelCase，三语言严禁显式 `null`/`None`）**：`type?`、`auth?`、`baseUrl?`、`endpoint?: { url?, query?, headers? }`、`outputLimitField?`；
- **确定性幂等解析（`resolveEffectiveProvider(provider, entry)`）**：
  1. 保持逻辑 `provider.id` 不变（同逻辑 Provider 内跨协议切换仍严格按 `<providerId>/<modelId>` 判定异源并剥离源绑定推理元数据），并在返回的 `models[]` 副本中剥离各模型条目的上述 5 项接入覆写键（保留全部 8 项能力/身份键），确保 `validateProvider(eff)` 恒合法且自定义 `Protocol` 装饰器对 `req.provider` 的运行时改写委托给 `DefaultProtocol` 时绝不被静默覆盖；
  2. `type` 取 `entry.type ?? provider.type ?? 'chat-completions'`（非法报 `400 unsupported-provider`）；
  3. `outputLimitField`：显式声明 `entry.outputLimitField` 时按有效 `type` 校验（不兼容报 `400 invalid-output-limit-field`）；省略且有效 `type` 与 Provider 默认 `type` 一致时继承 `provider.outputLimitField`；省略且 `entry.type` 与 Provider 默认 `type` 不同时 MUST 重置为有效 `type` 对应的默认上限字段，SHALL NOT 跨协议继承不兼容的 `provider.outputLimitField`；
  4. `auth` 采用整对象替换（`entry.auth ?? provider.auth`，非法报 `400 invalid-auth`）；
  5. 地址与网关选项：模型级严禁同时声明 `baseUrl` 与 `endpoint.url`（`400 invalid-provider-url`）；模型级 `baseUrl` 清除继承的 `endpoint.url` 并保留继承或覆写的 `endpoint.query`/`endpoint.headers`，模型级 `endpoint.url` 清除继承的 `baseUrl`，`endpoint: {}` 合法且完全继承 Provider 地址与网关选项；`endpoint.query` 与 `endpoint.headers` 按子字段替换继承（模型显式传 `{}` 可清空继承默认值，省略则继承 Provider 默认值）；
  6. 跨层认证头冲突校验：校验模型级 `endpoint.headers` 时仅拒绝 14 个保留头、`'x-api-key'` 与同对象大小写重名，并统一在解析出每条模型的有效 `auth` 与有效 `endpoint.headers` 后执行冲突检查——若有效认证方案为 `x-api-key` 且其自定义 `auth.header` 与有效 `endpoint.headers` 中任一键 ASCII 小写重名，MUST 在装配期以 `400 invalid-endpoint` 拒绝；若模型通过覆写 `auth` 或清空 `endpoint.headers` 消除了冲突，则允许通过；
- **绑定指纹零漂移、规范 `updateSurface` 比较与全链路生效**：`model_binding_hash` 计算时 MUST 将上述 5 项覆写键从 `descriptor.entry` 中剥离，并基于 `resolveEffectiveProvider(provider, entry)` 填充顶层有效 `type`/`address`/`query`/`headers`/`outputLimitField`/`auth`（既有单协议 Provider 按位完全一致，零 `409`）；三语言 `updateSurface` 规范 Provider 描述符统一归一化顶层及模型级覆写中的 `endpoint.headers` 键名与 `auth.header` 大小写（仅大小写变动返 `changed: false`）；全五类采样入口（`turn`/`sideband`/`probe`/`compaction`/`recall`）均 MUST 按有效 `auth.credentialRef` 解析密钥，并在派发至内置 `DefaultProtocol` 或自定义 `Protocol` 装饰器前物化有效 Provider 路由配置及剥离覆写键的能力条目（同 Provider 内共享 `wireModelId` 的跨协议模型经目录项直派时无歧义）。

#### Scenario: 代理 provider 使用通用协议
- **WHEN** 部署注册自命名 provider 并显式配置受支持协议与地址
- **THEN** 按该配置派发，不根据名称猜厂商、添加路径或启用认证回退

#### Scenario: 单逻辑多协议网关内混合三种协议、认证与地址且跨对话派生与全用途均使用规范目录键
- **WHEN** 宿主注册单一逻辑 Provider `router`（默认 `chat-completions` + `bearer`），其 `models[]` 中 `router/gpt-resp` 覆写 `type: 'openai-responses'` + 独立 `credentialRef`、`router/claude-msg` 覆写 `type: 'anthropic-messages'` + `auth: { scheme: 'x-api-key', credentialRef: 'anth' }` + `endpoint: { url, headers }`、`router/chat-base` 继承默认配置；主对话运行中通过 `steer` 在 `router/gpt-resp` 与 `router/claude-msg` 间切换、通过 `conversation_spawn` 派生默认绑定 `router/claude-msg` 的子画像（支持按模型参数派生的语言同时验证 `conversation_spawn({ model: 'router/claude-msg' })`），随后执行 `sideband`/`probe`/`compaction`/`recall`
- **THEN** 全部调用均按规范键 `router/<slug>` 校验放行（零 `400 model-not-allowed`、零合成 `--<protocol>` ID），各模型按各自有效协议线格式、目标 URL、认证头与 `credentialRef` 送达上游，自定义 `Protocol` 装饰器对 `req.provider` 的运行时改写完整生效不被回滚，且同 Provider 内跨模型切换自动剥离异源推理元数据

#### Scenario: 跨协议覆写自动重置不兼容 outputLimitField 并严格校验跨层认证头冲突
- **WHEN** Provider 声明 `type: 'chat-completions', outputLimitField: 'max_completion_tokens'` 且带 `endpoint.headers: { 'x-gw-auth': 'v' }`；模型 A 仅覆写 `type: 'anthropic-messages'`（未显式写 `outputLimitField`），模型 B 覆写 `auth: { scheme: 'x-api-key', header: 'X-GW-Auth', credentialRef: 'k' }` 但未清空 `endpoint.headers`
- **THEN** 模型 A 合法装配并在出站时使用 `anthropic-messages` 默认 `max_tokens`（不泄露 `max_completion_tokens`），模型 B 在装配期因跨层认证头冲突被 `400 invalid-endpoint` 拒绝

#### Scenario: 既有单协议 Provider 的 model_binding_hash 按位不变且多协议覆盖隔离影响面
- **WHEN** 对未声明模型级覆写的单协议 Provider 计算 `model_binding_hash`，另对多协议 Provider 仅修改模型 B 的覆写配置或仅调整模型覆写头键名大小写后通过 `updateSurface` 热更新
- **THEN** 单协议 Provider 的哈希与 `0.13.0` 基线按位完全一致（既有 v6 会话零 `409`）；仅调整覆写头大小写时三语言统一返回 `changed: false`，仅修改模型 B 实质配置时 `updateSurface` 返回 `changed: true` 且已绑定模型 A 的会话保持兼容不漂移
