# rewind.py

校验 operationId、目标安全点和 `expectedHead`，在一次批次中切换分支；旧分支事实仍存在，rewind 不撤销已经发生的 usage。

## 边界示例

客户端重试同一 operationId 时须取得同一切换结果。旧分支终态和真实外部调用保留；新 head 的产生不撤销已经提交的工具副作用。

[所属模块](README.md) · [示例文件](rewind.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)

## 前置与资格(设计 16 章)

- 忙时拒绝(在途调用/排队输入/待提交辅助工作/活动 loop/父级回调),不隐式取消、不等待。
- 提交前复核当前授权与收尾状态;`blocked` 与 `close` **不能**当作业务已收尾。
- 持久切换后,旧回调与旧观察失去交付资格(旧 epoch 不复活)。
