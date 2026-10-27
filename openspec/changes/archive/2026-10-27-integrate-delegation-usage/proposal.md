# 合并模型身份、用量与父子委派

## Why

模型身份与统计已在独立分支验收，父子委派在原 main 工作区并行实现。两者共用请求冻结、恢复、调查归属与统计入口，需要在 main 合并时保留双方验收修复，明确 ask、不同 child turn 和根调查子树的共同口径。

## What Changes

- main 合入已验收的 provider/model 与逐字段用量提交，保留并协调原目录 delegation。
- 输入统计包含原外部 submission 的子项及发送方 ask；公开根调查范围覆盖其监督子树，内部 child key 或生命周期 ID 不成为统计别名。
- ask 的 selected model 来自目标配置，执行归属及用量保留发送方；摘要继续继承被服务请求归属。
- rewind 后允许父主 conversation 没有当前 turn，旧 child 仍保留冻结身份和已消耗用量。
- 以同一公开 runner 比较委派、模型身份、逐字段计量、冷读取和恢复；保留已有历史验收记录。

## Capabilities

### Modified Capabilities

- `usage-statistics`：监督树范围、ask 分组及公开调查引用边界。

## Impact

沿用现有 SDK/HTTP usage 入口及字段，不增加查询维度、持久累计账本或后向兼容层。首次正式发布前整体、包和十项共同 schema 均保持 0.1.0。演示文件等无关用户改动保留，不纳入本次提交。delegation 本身的独立权限、唤醒和恢复复审由另一已授权任务另行提交，不混入合并修复。
