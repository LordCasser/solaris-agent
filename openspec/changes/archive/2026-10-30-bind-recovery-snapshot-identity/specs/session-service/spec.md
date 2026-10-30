## ADDED Requirements

### Requirement: 恢复扫描固定原对象身份

recover SHALL 固定本次扫描的原session对象；扫描/加载与创建初始化、删除的生命周期顺序 SHALL 协调，授权及执行等待 SHALL 位于扫描边界外。原对象被删除后，本次恢复 SHALL 跳过它，不按原ID恢复同ID新对象，不越过新对象的close。新对象仍可由宿主新的显式resume正常恢复。

#### Scenario: 授权等待期间删除并同ID重建
- **WHEN** recover已固定A/B，在A的execute授权等待期间，旧B被删除，同ID新B接纳输入并在第一次模型请求后被close
- **THEN** 放行A只恢复原快照中的有效对象，新B不新增模型调用且Journal字节不变；新的显式resume后新B可继续原输入

#### Scenario: 扫描等待受控I/O时关闭
- **WHEN** 扫描/冷加载受控I/O尚未结束，宿主关闭server
- **THEN** 关闭等待该I/O收尾后释放卷所有权，旧扫描不得在关闭后重新注册、修尾或派发
