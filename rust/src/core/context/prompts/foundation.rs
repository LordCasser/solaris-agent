//! L0 固定围栏资产:无工具围栏与材料隔离围栏。
//!
//! 资产随包编译进来(`include_str!`),文案修改只改 `.md` 不碰代码。

/// 无工具围栏:generation channel 使用。
pub(crate) const BASELINE: &str = include_str!("foundation/baseline.md");

/// 材料隔离围栏:带工具的 channel 备用,本轮无读取方。
#[allow(dead_code, reason = "L0 资产成对搬运,读取方随工具特性落地")]
pub(crate) const GUARD: &str = include_str!("foundation/guard.md");
