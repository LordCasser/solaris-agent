## ADDED Requirements

### Requirement: workflow 期限声明

workflow channel MAY 声明 `timeout_ms`（正整数，同一安全整数上界，0 拒绝），与 generation/interactive/loop 同形。声明后，服务 SHALL 在 workflow 输入接纳时把按该值计算的绝对期限写入输入记录；未声明时输入记录不带期限字段，行为与既有缺省一致。各执行门、停止收尾与恢复对 workflow 输入 SHALL 沿用与其他 kinds 相同的期限语义：已保存决定优先，过期中断在续行裁决前按 `deadline` 收尾且不再派发，同一输入的恢复不刷新其期限。rewind 后的显式续行 SHALL 按新接纳时刻计算自己的期限，不继承原输入（见 [timeline-branches](../../specs/timeline-branches/spec.md)）。session 配置面的 `limits.timeoutMs` SHALL 以 channel 声明值为上限对 workflow 开放；channel 未声明时配置面不接受该键。声明期限能拒绝逾期的成功提交，不承诺停机期间按时交付。

#### Scenario: 声明期限后的接纳与过期
- **WHEN** workflow channel 声明 `timeout_ms` 并接纳输入，执行跨过该期限
- **THEN** 输入记录携带按接纳时刻计算的绝对期限；过期后的阶段提交、完成与采样按 `deadline` 拒绝，已保存决定优先于期限收尾

#### Scenario: 未声明的缺省行为
- **WHEN** workflow channel 未声明 `timeout_ms`
- **THEN** 输入记录不带期限字段，接纳、推进与恢复行为与既有缺省一致

#### Scenario: 崩溃跨期限的恢复
- **WHEN** 已接纳输入的执行被中断，期限在其后过期，宿主显式 recover
- **THEN** 该输入按 `deadline` 收尾且不再派发；不因恢复重新计算期限

#### Scenario: 从已过期流程建立续行
- **WHEN** 原输入已过期收尾，调用方从其合法安全点显式接纳新 requestId 续行
- **THEN** 新输入按自己的接纳时刻计算新期限与预算，原输入终态不变

#### Scenario: 配置面只收紧
- **WHEN** channel 声明 `timeout_ms` 并开放配置面 `limits.timeoutMs`（上限为声明值），会话选取了一个不大于上限的值
- **THEN** 该输入的期限按选取值计算且不晚于按声明值计算的期限；channel 未声明时配置面拒绝该键
