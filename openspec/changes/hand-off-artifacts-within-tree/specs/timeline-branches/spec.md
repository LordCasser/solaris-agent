## MODIFIED Requirements

### Requirement: 路径固定的读取与来源授权

历史、工具事实、材料和程序状态 SHALL 按所选分支的可达事实闭包读取，固定分支、逻辑 head 及物理提交上界。继承引用不改变原调查、submission、turn 或 callRef 的归属，不使未继承的兄弟分支事实可用。读取与执行 SHALL 重新检查当前权限及该闭包必需来源，不能使用整文件来源集合替代分支范围，也不能遗漏共享前缀。

rewind SHALL 在当前操作权之外，复核目标 point 固定历史的 read 与原产出资源读取权；interactive 使用目标主 conversation，workflow 使用目标 checkpoint 已采用调查的原历史闭包。操作不得把当前 head 的较晚来源混入目标授权。相同 operationId 的原回执重试也 SHALL 复核该目标当前读取权；授权后在最终提交边界重新核对幂等记录、完整 expectedHead 及开放工作，不能用授权前的 current 覆盖回调期间已提交的结果。

`read_artifact` SHALL 在读取证据字节前确认引用由所选路径、目标 conversation 的实际调用拥有；作为唯一跨对话例外，若该引用为 `p1.<64位小写十六进制>` 且已在同一 session、同一分支路径、同一输入归属树内经 [conversation-delegation](../conversation-delegation/spec.md) 的显式 `send(artifactRef)` 提交并由该目标 conversation 消费，则目标 conversation 可按其受信绑定的真实原生产者寻址该引用。未消费（`pending` 或 `discarded`）的交接、裸 64 位旧引用、以及跨输入归属树或兄弟分支的引用均不在该例外范围内，统一按不可寻址返回 `artifact-not-found` 且零授权问询。对可寻址引用，先以原读取参数进行 `read_artifact` 操作读取授权，再以原产出工具的 prepared 参数复核该具体材料的读取权；两项均只携带该产出的声明来源。操作授权不能被产出工具授权替换，产出工具授权也不能被系统工具的空来源替代。操作授权拒绝或不明时不得读取证据；通过后，仅可为构造资源授权解开既有 prepared 参数快照，不向模型交付该快照。产出资源授权拒绝或不明时不读取证据结果正文、不交付请求切片，沿用原拒绝或 blocked 语义；不因共享文件里存在引用而取得兄弟分支材料。

#### Scenario: 兄弟分支包含已撤权材料
- **WHEN** 只有 A3 之后的 A4 依赖已失权材料，B 在 A3 分叉且不依赖该材料
- **THEN** 不因 A4 留在同一 session 中而阻塞 B；若失权材料属于共享前缀的必需来源，则拒绝交付或阻塞执行，不删去该来源后继续

#### Scenario: 跨分支工具证明
- **WHEN** B 的父流程尝试使用 A4 的工具成功事实满足当前阶段
- **THEN** 拒绝该引用；安全点明确继承的较早事实可按原身份只读访问，不能伪装成 B 的新工具调用

#### Scenario: 仅消费后的同树同分支交接可读
- **WHEN** 子对话在同一分支、同一输入归属树内通过 `send(artifactRef)` 提交交接给父轮；在父轮消费前、跨分支 rewind 至交接前安全点后、以及在原分支完成消费后分别尝试 `read_artifact`
- **THEN** 消费前与跨分支/分叉后均返回 `artifact-not-found` 且零宿主问询；仅在原分支完成消费后可进入两道 `read` 门并按真实原生产者续读
