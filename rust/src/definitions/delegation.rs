//! 公开委派声明:受监督 child 目标与递归上限(conversation-delegation@0.1.0)。
//!
//! `targets` 把每个目标名映射到一份普通 conversation 配置(与 workflow 命名
//! 配置同形);目标必须声明 `end` schema:child 只能像隔离调查一样经 `end`
//! 候选完成。`maxGeneration` 是非负代数上限,`maxChildren` 是同 session 内
//! 未收尾 child 的并发上限。

use std::collections::HashSet;

use super::generation_channel::valid_name;
use super::provider::SAFE_INTEGER;
use super::workflow_channel::{WorkflowConfiguration, frozen};
use crate::errors::{Error, Result};

/// 一份已冻结的委派声明;随 session 装配一起冻结。
#[derive(Clone, Debug, Default)]
pub struct Delegation {
    /// 代数上限:interactive 主 conversation 为第 0 代,child 为 parent+1。
    pub max_generation: u64,
    /// 同 session 内未全部收尾 child 的并发上限(正整数)。
    pub max_children: u64,
    /// 目标名 → 普通 conversation 配置;可为空(不存在合法创建目标)。
    pub targets: Vec<WorkflowConfiguration>,
}

impl Delegation {
    /// 按名字取一个目标配置。
    pub fn target(&self, name: &str) -> Option<&WorkflowConfiguration> {
        self.targets.iter().find(|target| target.name == name)
    }
}

/// 校验并冻结一份委派声明。
///
/// 目标配置复用 workflow 命名配置的冻结规则(模型目录身份、采样上限、工具
/// 名单与 `end` schema),另要求每个目标带 `end` schema 且名字唯一。
pub fn define_delegation(mut declaration: Delegation) -> Result<Delegation> {
    let invalid = || Error::new("invalid-delegation", 400);
    if declaration.max_generation > SAFE_INTEGER
        || !(1..=SAFE_INTEGER).contains(&declaration.max_children)
    {
        return Err(invalid());
    }
    let mut names = HashSet::new();
    for target in &mut declaration.targets {
        if !valid_name(&target.name) || !names.insert(target.name.clone()) {
            return Err(invalid());
        }
        frozen(target)?;
        if target.end.is_none() {
            return Err(invalid());
        }
    }
    Ok(declaration)
}

#[cfg(test)]
mod tests {
    use super::{Delegation, define_delegation};
    use crate::definitions::WorkflowConfiguration;
    use serde_json::json;

    fn target(name: &str) -> WorkflowConfiguration {
        WorkflowConfiguration {
            name: name.into(),
            model: "prov/text".into(),
            instructions: "Probe deeply.".into(),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }
    }

    fn declaration(targets: Vec<WorkflowConfiguration>) -> Delegation {
        Delegation {
            max_generation: 2,
            max_children: 4,
            targets,
        }
    }

    #[test]
    fn accepts_targets_with_end_schemas_and_empty_target_maps() {
        let defined = define_delegation(declaration(vec![target("probe")])).unwrap();
        assert_eq!(defined.max_generation, 2);
        assert!(defined.target("probe").is_some());
        assert!(
            define_delegation(declaration(Vec::new())).is_ok(),
            "空 targets 没有合法创建目标"
        );
    }

    #[test]
    fn rejects_malformed_declarations() {
        let error = |declared: Delegation| define_delegation(declared).unwrap_err().code;
        let mut zero_children = declaration(vec![target("probe")]);
        zero_children.max_children = 0;
        assert_eq!(error(zero_children), "invalid-delegation");
        let mut duplicated = declaration(vec![target("probe"), target("probe")]);
        duplicated.max_children = 2;
        assert_eq!(error(duplicated), "invalid-delegation");
        let mut bad_name = declaration(vec![target("bad name")]);
        bad_name.max_children = 2;
        assert_eq!(error(bad_name), "invalid-delegation");
        let mut no_end = declaration(vec![WorkflowConfiguration {
            end: None,
            ..target("probe")
        }]);
        no_end.max_children = 2;
        assert_eq!(error(no_end), "invalid-delegation");
        let mut bad_model = declaration(vec![WorkflowConfiguration {
            model: "prov".into(),
            ..target("probe")
        }]);
        bad_model.max_children = 2;
        assert_eq!(error(bad_model), "invalid-model");
    }
}
