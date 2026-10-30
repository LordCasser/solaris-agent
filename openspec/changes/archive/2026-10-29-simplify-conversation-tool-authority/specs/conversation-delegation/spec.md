## MODIFIED Requirements

### Requirement: 权限单向收紧与控制归属
子项用户工具 SHALL 由 channel 上限、目标 conversation 配置、原输入冻结选择与创建时当前授权确定，不与父 conversation 自己的用户工具集合求交。子项出生上限 SHALL 持久保存，后续授权或新默认值不得扩张原 child。子项只取得显式材料与获准的固定 channel 材料，不复制父或兄弟历史；来源、模型及具体工具参数在派发和采用时仍检查当前授权。

生命周期观测和取消 SHALL 只作用于同一 turn 创建的直接 child；ask/send 按既有归属树和当前读取权限工作，不转移生命周期归属。代数、target、容量、稳定 key、原期限、取消及收尾保持既有合同。

material、ask/send、摘要和后续转述 SHALL 保留真实稳定来源。读取工具产生的材料 SHALL 检查原工具来源、参数及当前 read 授权，但 SHALL NOT 要求来源工具属于接收方可执行工具集合。权限检查只涉及当前上下文实际采用或明确交付的来源，不聚合无关父兄弟历史。系统调用在异步授权后、提交前仍核对原执行资格和停止。

#### Scenario: 异构父子工具
- **WHEN** 父仅能执行 A，已执行 A 后创建仅配置 B 的获准 target，交付材料的 read 授权成立
- **THEN** child 可执行 B，不能执行 A；不得因父未获 B 或 child 未获 A 拒绝创建

#### Scenario: 材料读取被拒绝
- **WHEN** target 工具选择合法，但接收方对交付材料的当前 read 授权失败
- **THEN** 创建或 send/ask 明确拒绝，原来源继续保存，不通过删除来源绕过

#### Scenario: 子项控制父或兄弟
- **WHEN** 调用方伪造来源引用、控制兄弟或跨输入 child
- **THEN** 按原真实性及归属合同拒绝，不因执行权与读取权分开而扩大控制范围

#### Scenario: 授权后来放宽
- **WHEN** child 创建后全局注册、配置或当前授权扩大
- **THEN** 原出生工具上限保持，恢复不取得新工具
