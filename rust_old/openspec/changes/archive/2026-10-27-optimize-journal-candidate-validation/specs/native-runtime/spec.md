## ADDED Requirements

### Requirement: Rust Journal 写集与完整重放等价

Rust Journal SHALL 在已完整验证的前缀上按写集应用原逐记录规则，并保留旧引用可能失效时的完整验证。不可变记录、冻结 payload/result、配对、安全点父子关系、history-base 与 compaction 来源不得因未写入旧 key 而跳过。init 和当前 branch/head 约束 SHALL 每批检查。冷 open 与 repair SHALL 对每个完整批次及最终状态运行完整 validator，不能只检查尾行。

#### Scenario: 原输入正文影响旧压缩请求
- **WHEN** 本批改写旧 input 正文，或新增 input 复用旧 turn 并覆盖来源索引
- **THEN** 本批完整校验旧压缩请求的来源，拒绝与保存历史不一致的正文

#### Scenario: 不相关记录不复制 timeline root 表
- **WHEN** 本批只更新 state、attempt 或 request
- **THEN** 新旧候选共享原 timeline 索引 Arc；记录表的未变正文共享，旧快照不变

#### Scenario: 写入所有者的 future 被丢弃
- **WHEN** 阻塞提交已取得 owned guard，调用方 future 被丢弃且 close 等待
- **THEN** 提交继续按原顺序完成至多一次发布，close 等待 guard 释放；完整行丢回执后冷重建得到同一结果，失败仍不发布候选
