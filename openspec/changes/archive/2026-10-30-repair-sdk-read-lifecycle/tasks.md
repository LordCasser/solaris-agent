## TypeScript
- [x] 修复事实 child scope/身份、生命周期检查和 response 基础授权；核对 recover/delete，见[原生设计](../../../../typescript/docs/architecture.md)。
- [x] 补失败/竞争回归，验证空页、inline/artifact、旧 turn/输入、授权等待和同 ID 重建。
- [x] 原生回归、类型构建及实际 tarball 源码外消费通过。

## Python
- [x] 修复事实读取生命周期和 response 基础授权；核对 child/身份与 recover，见[原生设计](../../../../python/docs/architecture.md)。
- [x] 补删除与授权交付竞争、完整撤权、正确 child 及原绑定读取回归。
- [x] 原生回归及默认/MCP 的 sdist→wheel 源码外消费通过。

## Rust
- [x] 修复 recover/delete 原对象资格与未初始化写入，核对事实及请求读合同，见[原生设计](../../../../rust/docs/architecture.md)。
- [x] 原授权门闩反例、无空文件/二次 cold recover、旧实例和句柄读回归通过。
- [x] 默认/MCP 原生回归、examples、fmt 和实际 crate 源码外消费通过；共同验收后清理 target。

## Acceptance
- [x] 审查 R01/R03/R04/R05/R06 的反例全部转换为正常回归，记录三语言验证。
- [x] 相关共同合同复验、版本/strict/diff 检查通过；更新审查状态与实现矩阵。
- [x] 全部实现和分发消费完成后合入根合同并归档。

验收记录（2026-10-30）：TypeScript 375/375、check、tarball 1/1；Python 476/476、默认/MCP sdist→wheel；Rust 默认/MCP、examples、fmt、实际 crate 默认/MCP消费均通过。根 HTTP 15、workflow 15、delegation 4、session-management 11、context 9、activity 8，共62项三语言一致。R02仍在独立change推进，未计入本次修复。
