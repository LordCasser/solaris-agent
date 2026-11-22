//! 公开 generation channel 声明:无工具单次 channel 的配置与输出读取。

use std::sync::Arc;

use serde_json::Value;

use super::channel::RecallDeclaration;
use super::configuration::InstructionPresets;
use super::provider::{SAFE_INTEGER, split_model};
use crate::errors::{Error, Result};

/// 输出校验回调:拿到完整正文与原始输入,返回业务结果或失败。
pub type ReadOutput = Arc<dyn Fn(&str, &Value) -> Result<Value> + Send + Sync>;

/// 一个无工具单次 channel 的部署声明。
///
/// generation 结构上无法声明工具;字段直接构成冻结后的配置。
/// `read_output` 是回调,不参与 Debug。
#[derive(Clone, Default)]
pub struct GenerationChannel {
    pub name: String,
    pub version: String,
    /// `provider/model` 目录身份。
    pub model: String,
    pub instructions: String,
    /// 输出 token 上限;缺省时取目录模型上限。
    pub max_output_tokens: Option<u64>,
    /// 执行期限上限(毫秒,`limits.timeoutMs`);缺省不设期限。
    pub timeout_ms: Option<u64>,
    pub read_output: Option<ReadOutput>,
    /// 公开配置面声明;`None` 表示本 channel 不开放配置。
    ///
    /// 装配时冻结成 `{options, values}` 快照(`None` 保持 `None`),随后写进
    /// session 初始化记录;私有指令正文与目录不留在快照里。
    pub configuration: Option<Value>,
    /// 声明期捕获的私有指令预设正文;公开快照只留 `{label}`。
    ///
    /// 由 [`super::configuration::capture_instruction_presets`] 在冻结前从同一份
    /// `configuration` 声明填写(不另开 API)。`generate` 的系统前缀按输入固定的
    /// 预设 id 从这里取正文,不写进日志。
    pub instruction_presets: InstructionPresets,
    /// 声明期捕获的 skills 目录与 `ids` 是否省略。公开快照与 Debug 都不含目录。
    pub knowledge: super::configuration::KnowledgeCapture,
    /// generation 不接受召回声明;显式提供时装配以 `invalid-channel` 拒绝。
    pub recall: Option<RecallDeclaration>,
}

impl GenerationChannel {
    pub fn kind(&self) -> &'static str {
        "generation"
    }
}

impl std::fmt::Debug for GenerationChannel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GenerationChannel")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("model", &self.model)
            .field("max_output_tokens", &self.max_output_tokens)
            .field("timeout_ms", &self.timeout_ms)
            .field("read_output", &self.read_output.is_some())
            .field("configuration", &self.configuration)
            .finish()
    }
}

/// 校验并冻结一份 generation channel 声明。
pub fn define_generation_channel(mut channel: GenerationChannel) -> Result<GenerationChannel> {
    if !valid_name(&channel.name) {
        return Err(Error::new("invalid-channel-id", 400));
    }
    if channel.version.is_empty() {
        return Err(Error::new("invalid-channel", 400));
    }
    if channel.recall.is_some() {
        return Err(Error::new("invalid-channel", 400));
    }
    split_model(&channel.model)?;
    if channel.max_output_tokens == Some(0) {
        return Err(Error::new("invalid-sampling", 400));
    }
    if channel
        .timeout_ms
        .is_some_and(|timeout| timeout == 0 || timeout > SAFE_INTEGER)
    {
        return Err(Error::new("invalid-limits", 400));
    }
    let declaration = channel.configuration.take();
    let presets = super::configuration::capture_instruction_presets(declaration.as_ref());
    if !presets.is_empty() {
        channel.instruction_presets = presets;
    }
    super::configuration::adopt_knowledge(&mut channel.knowledge, declaration.as_ref());
    channel.configuration = super::configuration::freeze_surface(
        &super::Channel::Generation(channel.clone()),
        declaration,
        None,
    )?;
    Ok(channel)
}

/// channel id:字母数字起始,后续允许 `-`/`_`,最长 64;两种 kind 共用。
pub(super) fn valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    let head_ok = chars.next().is_some_and(|c| c.is_ascii_alphanumeric());
    head_ok
        && name.chars().count() <= 64
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

#[cfg(test)]
mod tests {
    use super::{GenerationChannel, SAFE_INTEGER, define_generation_channel};

    fn channel(name: &str, model: &str) -> GenerationChannel {
        GenerationChannel {
            name: name.into(),
            version: "1".into(),
            model: model.into(),
            instructions: "answer".into(),
            ..Default::default()
        }
    }

    #[test]
    fn rejects_malformed_declarations() {
        let error = |value| define_generation_channel(value).unwrap_err().code;
        assert_eq!(error(channel("-gen", "prov/text")), "invalid-channel-id");
        assert_eq!(error(channel("gen", "prov")), "invalid-model");
        assert_eq!(error(channel("gen", "/text")), "invalid-model");
        let mut empty_version = channel("gen", "prov/text");
        empty_version.version = String::new();
        assert_eq!(error(empty_version), "invalid-channel");
        let mut zero_limit = channel("gen", "prov/text");
        zero_limit.max_output_tokens = Some(0);
        assert_eq!(error(zero_limit), "invalid-sampling");
        let mut zero_timeout = channel("gen", "prov/text");
        zero_timeout.timeout_ms = Some(0);
        assert_eq!(error(zero_timeout), "invalid-limits");
        let mut huge_timeout = channel("gen", "prov/text");
        huge_timeout.timeout_ms = Some(SAFE_INTEGER + 1);
        assert_eq!(error(huge_timeout), "invalid-limits");
    }

    #[test]
    fn accepts_a_complete_declaration() {
        let mut defined = define_generation_channel(channel("gen_1", "prov/text")).unwrap();
        assert_eq!(defined.kind(), "generation");
        assert_eq!(defined.model, "prov/text");
        assert_eq!(defined.timeout_ms, None);
        defined.timeout_ms = Some(20);
        assert!(define_generation_channel(defined).is_ok());
    }
}
