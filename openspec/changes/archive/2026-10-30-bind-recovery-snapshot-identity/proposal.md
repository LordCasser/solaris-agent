## Why

[修复追审F01](../../../../docs/reviews/sdk-repair-followup/README.md)证明TypeScript/Python的recover仅保留ID，A授权等待期间删除并重建B后，会恢复新B并跨过它后来的close。Rust原对象快照对照正确。

## What Changes

- 恢复扫描固定仍存在且已初始化的原对象，创建/删除与扫描在同一存储生命周期边界协调。
- 授权及恢复执行在扫描边界之外进行；旧对象失效后跳过，不按ID重新绑定新对象。
- 三语言加入公开授权门闩回归及真实分发消费，确认新对象只会被新的显式resume唤醒。

## Impact

这是既有恢复/删除合同的修复，不新增代次账本或公共接口；版本和schema保持首次发布前0.1.0。
