## Design-only debt

- [x] 1.1 独立复现 full/hot 接受、当前和旧 snapshot payload KeyError、独立 cold 拒绝，确认没有旧 node 写入。
- [x] 1.2 记录共享 turns 优先及固定 View 缺失新 key 的机制与公开 UUID turn 边界。
- [ ] 1.3 选择固定 head 来源查找规则，评估未绑定 head 的投影；此项未实施。

## Future validation

- [ ] 2.1 增加合法新 turn、alias、缺失来源、不同分支/旧 snapshot、full/hot/cold 及追加失败验证。
- [ ] 2.2 完成原生回归、实际包消费和独立审查后再决定归档。
