## ADDED Requirements

### Requirement: 直接请求同 key 在途唯一

宿主 MAY 在一次 advance 中以原生异步组合同时等待不同稳定 key 的直接请求，各请求保持独立的冻结请求、attempt 与预算身份。同一 invocation 内同 key 的在途直接请求 SHALL 唯一：第二条调用在命名配置解析、缓存查找与第二次外部动作之前以 `invalid-workflow-call` 拒绝，不冻结新请求、不登记 attempt、不产生第二次 provider 调用。原调用完成后，同 key 的后续顺序调用仍按既有语义返回完成缓存正文或重放已判定失败。直接请求在途集合 SHALL 独立于调查在途集合：在途直接请求不阻塞 `save`/`finish`，不改变 advance 返回时的在途调查裁决，恢复的新 invocation 不继承在途集合。loop 单轮沿用同一消费者。

#### Scenario: 同 key 第二次在途直接请求
- **WHEN** 第一次 `request(key)` 尚在等待模型，宿主以原生异步组合再次调用同 key `request`
- **THEN** 第二次返回 `invalid-workflow-call`，不冻结新请求、不登记 attempt，provider 只收到第一次的调用；第一次完成后同 key 的顺序调用返回缓存正文，provider 调用数不再增加

#### Scenario: 在途直接请求不阻塞阶段提交
- **WHEN** 一条直接请求仍在途，宿主调用 `save` 保存阶段结果
- **THEN** `save` 按既有语义提交，不因在途直接请求被拒绝

#### Scenario: 不同 key 直接请求重叠
- **WHEN** 宿主同时等待 K1 与 K2 两条直接请求
- **THEN** 两次外部等待可重叠，缓存条目各按自身 key 提交，后提交者保留先提交者的检查点项
