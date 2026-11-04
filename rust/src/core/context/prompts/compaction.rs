//! 摘要请求的固定指令资产:五节模板与 `[ref:ID]` 引用约定。
//!
//! 资产随包编译进来(`include_str!`),文案修改只改 `.md` 不碰代码;读取方是
//! [compaction](../compaction.rs),它把这份文本原样作为摘要请求的 system 消息。

/// 摘要指令:五节普通文本、`[ref:ID]` 引用既有标识、不开放工具。
pub(crate) const SUMMARY: &str = include_str!("compaction/summary.md");

/// 摘要指令的规范化正文:去掉首尾空行,内容逐字保留。
///
/// 资产文件以换行结尾,直接当消息正文会让同一份指令出现两种字节形态;请求
/// 冻结后要能重放,所以这里收敛成一个确定形态。
pub(crate) fn summary_instructions() -> &'static str {
    SUMMARY.trim()
}

#[cfg(test)]
mod tests {
    use super::summary_instructions;

    #[test]
    fn the_asset_carries_the_five_headings_and_the_citation_marker() {
        let instructions = summary_instructions();
        for heading in [
            "任务与约束",
            "事实与证据",
            "已完成动作",
            "未决问题",
            "当时的工作位置",
        ] {
            assert!(instructions.contains(heading), "缺少章节 {heading}");
        }
        assert!(instructions.contains("[ref:ID]"), "引用形态必须是 [ref:ID]");
        assert!(instructions.contains("No tools"), "摘要请求不开放工具");
    }

    #[test]
    fn the_instructions_have_one_normalized_shape() {
        let instructions = summary_instructions();
        assert_eq!(instructions, instructions.trim());
        assert_eq!(instructions, summary_instructions());
    }
}
