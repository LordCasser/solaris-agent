//! 会话配置面:创建快照的只读视图(D1)与稀疏显式层的整体替换(D2)。
//!
//! 公开视图是纯派生:声明投影与宿主默认值在创建批冻结进 session 初始化记录的
//! `configuration` 字段(`options` 与 `values`),运行期只在它之上叠加当前 head
//! 的稀疏显式层。因此读写都不看当前 channel,也不另存一份公开账:
//! [`EXPLICIT_KEY`](crate::definitions::EXPLICIT_KEY) 只保存被选字段。
//!
//! 有分支的 session(interactive/workflow)另在 `configuration:<branchId>` 保留
//! 该分支自己的当前层:rebind 能清空它而不移动分支头,而新分支在没有该记录时
//! 沿 head 的祖先链继承当时生效的层。两层不一致时,下一次业务提交把分支层抄
//! 进同批(`carry_explicit_layer`),使之后从那个节点分叉的分支也继承清空。
//!
//! 分工:`configuration()` 只读(一次 `read` 三态、零追加、零派发);
//! `configure()` 是唯一的写入入口(完整替换、单批原子提交)。声明形状校验与
//! 显式层合并规则在 [definitions/configuration](../definitions/configuration.rs),
//! 提交锁、镜像与通知边界在 [state](state.rs),rebind 的清空在同一批里由
//! [rebind](rebind.rs) 组装。

use std::collections::{BTreeMap, HashSet};

use serde_json::{Map, Value, json};

use super::Decision;
use super::Session;
use super::SessionKind;
use super::handle::Registration;
use super::state::SessionState;
use crate::definitions::provider::split_model;
use crate::definitions::{
    EXPLICIT_KEY, SNAPSHOT_FIELD, accept_explicit, branch_explicit_id, project_values,
};
use crate::errors::{Error, Result};
use crate::records::timeline;
use crate::session::state::change;
use crate::util::clone;

pub(crate) struct BoundModel {
    pub(crate) provider: Value,
    pub(crate) entry: Value,
}

impl Session {
    /// 公开配置视图 `{sessionId, commitSeq, branchId?, options, values}`。
    ///
    /// `options` 取自创建批冻结的声明投影,`values` 是创建快照的宿主默认值被
    /// 当前 head 的显式层覆盖后的结果;没有该快照(未声明,或旧日志)返回空
    /// `options`/`values`。有 `current` 时附带它的 `branchId`,否则省略该键。
    /// 读取只做一次 session 元数据 `read` 三态检查:不追加、不派发、不恢复。
    pub fn configuration(&self) -> Result<Value> {
        self.check("read")?;
        let view = {
            let state = self.lock();
            configuration_view(&state, self.session_id())?
        };
        self.filter_discoverable(view)
    }

    /// 完整替换显式层并返回同一形状的公开视图。
    ///
    /// 次序固定:形状(未知字段、`null`、重复项、类型、范围、未声明选择器、
    /// 模型-输出组合),然后 `configure` 三态,然后分支,再是对显式 `discoverableSkills`
    /// 逐项核对当前 `read` 并验证成员资格、以及所选模型与 `knowledge` 的当前授权,
    /// 提交前准备已授权回执并在同一次提交锁内复查关闭与 head 后追加。`values` 为 `{}`
    /// 清空显式层,回到创建快照的宿主默认。同值零追加;本路径不碰输入、队列、
    /// 执行或 binding 记录,也不要求 session 空闲。
    pub fn configure(&self, values: &Value, expected_branch: Option<&str>) -> Result<Value> {
        let (options, defaults) = {
            let state = self.lock();
            surface(&state)?
        };
        let explicit = accept_explicit(&options, &defaults, values, &self.configuration_models())?;
        self.check("configure")?;
        let captured = self.configuration_branch(expected_branch)?;
        self.authorize_discoverable_choice(&explicit, &options)?;
        self.authorize_explicit(&explicit)?;
        let (changed, candidate) = {
            let state = self.lock();
            recheck_head(&state, captured.as_ref())?;
            let current = state.explicit_layer()?;
            let view = configuration_view(&state, self.session_id())?;
            (current != explicit, view)
        };
        if !changed {
            return self.filter_discoverable(candidate);
        }
        // 提交前验证回执可交付,避免写出已知无法返回回执的配置更新。
        let mut preview = candidate;
        preview["values"] = project_values(&defaults, &explicit)?;
        self.filter_discoverable(preview)?;
        let committed = {
            let mut state = self.lock();
            if self.closing() {
                return Err(Error::new("session-closed", 503));
            }
            recheck_head(&state, captured.as_ref())?;
            if state.explicit_layer()? != explicit {
                let mut changes = vec![change(EXPLICIT_KEY.to_owned(), explicit.clone())];
                if let Some((branch_id, _)) = &captured {
                    changes.push(change(branch_explicit_id(branch_id), explicit.clone()));
                }
                state.append(&changes)?;
            }
            configuration_view(&state, self.session_id())?
        };
        self.filter_discoverable(committed)
    }

    /// 显式 `discoverableSkills` 先逐项问当前 `read(skill:<id>)`,再检查允许集成员资格。
    ///
    /// 失权与不可确认对隐藏 ID 和未声明 ID 给出同一授权结果,失败零写入。
    fn authorize_discoverable_choice(&self, explicit: &Value, options: &Value) -> Result<()> {
        let Some(listed) = explicit.get("discoverableSkills") else {
            return Ok(());
        };
        let Some(listed) = listed.as_array() else {
            return Err(Error::new("invalid-configuration", 400));
        };
        let mut ids = Vec::with_capacity(listed.len());
        for item in listed {
            let Some(id) = item.as_str() else {
                return Err(Error::new("invalid-configuration", 400));
            };
            match self.source_decision(&[format!("skill:{id}")]) {
                Decision::Allow => ids.push(id),
                Decision::Deny => return Err(Error::new("forbidden", 403)),
                Decision::Unknown => return Err(Error::new("authorization-unavailable", 503)),
            }
        }
        let allowed: HashSet<&str> = options
            .get("discoverableSkills")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        for id in ids {
            if !allowed.contains(id) {
                return Err(Error::new("invalid-configuration", 400));
            }
        }
        Ok(())
    }

    /// 仅投影当前 `read` 明确放行的 `discoverableSkills` ID;任一不可确认返回 503、零部分视图。
    fn filter_discoverable(&self, mut view: Value) -> Result<Value> {
        let option_ids: Option<Vec<String>> = view
            .get("options")
            .and_then(|o| o.get("discoverableSkills"))
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            });
        let value_ids: Option<Vec<String>> = view
            .get("values")
            .and_then(|v| v.get("discoverableSkills"))
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            });
        if option_ids.is_none() && value_ids.is_none() {
            return Ok(view);
        }
        let mut seen = Vec::new();
        for id in option_ids
            .iter()
            .flatten()
            .chain(value_ids.iter().flatten())
        {
            if !seen.contains(id) {
                seen.push(id.clone());
            }
        }
        let mut readable = HashSet::new();
        for id in &seen {
            match self.source_decision(&[format!("skill:{id}")]) {
                Decision::Allow => {
                    readable.insert(id.as_str());
                }
                Decision::Deny => {}
                Decision::Unknown => return Err(Error::new("authorization-unavailable", 503)),
            }
        }
        if let Some(ids) = option_ids {
            let filtered: Vec<String> = ids
                .into_iter()
                .filter(|id| readable.contains(id.as_str()))
                .collect();
            view["options"]["discoverableSkills"] = json!(filtered);
        }
        if let Some(ids) = value_ids {
            let filtered: Vec<String> = ids
                .into_iter()
                .filter(|id| readable.contains(id.as_str()))
                .collect();
            view["values"]["discoverableSkills"] = json!(filtered);
        }
        Ok(view)
    }

    /// 会话绑定位置上的模型目录条目,键为 `provider/model`。
    pub(crate) fn configuration_models(&self) -> BTreeMap<String, Value> {
        let registration = self.registration();
        let mut models = BTreeMap::new();
        for provider in bound_providers(self.provider(), &registration) {
            absorb(&mut models, provider);
        }
        models
    }

    /// 在 channel、命名配置与委派目标的同一个目录范围内解析完整模型 key。
    pub(crate) fn resolve_bound_model(&self, key: &str) -> Result<BoundModel> {
        let (provider_id, model_id) = split_model(key).map_err(|_| corrupt())?;
        let registration = self.registration();
        bound_providers(self.provider(), &registration)
            .filter(|provider| provider["id"].as_str() == Some(provider_id))
            .filter_map(|provider| {
                let entry = provider["models"]
                    .as_array()?
                    .iter()
                    .find(|entry| entry["id"].as_str() == Some(model_id))?;
                Some((provider, entry))
            })
            .last()
            .map(|(provider, entry)| BoundModel {
                provider: provider.clone(),
                entry: entry.clone(),
            })
            .ok_or_else(corrupt)
    }

    /// 模型执行门沿用会话描述，并附上这次实际执行的完整目录 key。
    pub(crate) fn check_model_execute(&self, model: &str) -> Result<()> {
        super::decide(
            self.authorize(),
            &json!({
                "action": "execute",
                "channel": self.channel().name(),
                "sessionId": self.session_id(),
                "principal": self.principal(),
                "model": model,
            }),
        )
    }

    /// 校验提交的分支确认,返回提交锁内要复查的 `(branchId, head)` 整对。
    ///
    /// generation 与 loop 没有分支:显式给出分支是 `unsupported-capability`,
    /// 省略则不捕获任何东西。有分支的 session 要求非空 string 且等于当前
    /// 分支;只有 head 不够——空新分支仍指向它分叉的 node。
    fn configuration_branch(
        &self,
        expected_branch: Option<&str>,
    ) -> Result<Option<(String, String)>> {
        let state = self.lock();
        if !matches!(state.kind, SessionKind::Interactive | SessionKind::Workflow) {
            return match expected_branch {
                Some(_) => Err(Error::new("unsupported-capability", 400)),
                None => Ok(None),
            };
        }
        let branch_id = expected_branch
            .filter(|branch_id| !branch_id.is_empty())
            .ok_or_else(|| Error::new("invalid-branch-id", 400))?;
        let current = current_of(&state).ok_or_else(corrupt)?;
        let branch = current_field(current, "branchId")?;
        let head = current_field(current, "head")?;
        if branch_id != branch {
            return Err(Error::new("stale-branch", 409));
        }
        Ok(Some((branch.to_owned(), head.to_owned())))
    }

    /// 检查本次选中模型与 skills 的当前权限;宿主默认与旧选择不问。
    ///
    /// 替换是完整的,所以只有本次真正被选的模型与知识项进入授权描述;
    /// 历史选择与未使用的默认值都不再要求权限。
    fn authorize_explicit(&self, explicit: &Value) -> Result<()> {
        let mut seen: Vec<&str> = Vec::new();
        if let Some(conversations) = explicit.get("conversations").and_then(Value::as_object) {
            for choice in conversations.values() {
                let Some(model) = choice.get("model").and_then(Value::as_str) else {
                    continue;
                };
                if seen.contains(&model) {
                    continue;
                }
                seen.push(model);
                self.authorize_configure_material(Some(model), None)?;
            }
        }
        if let Some(knowledge) = explicit
            .get("knowledge")
            .and_then(Value::as_array)
            .filter(|knowledge| !knowledge.is_empty())
        {
            let sources: Vec<String> = knowledge
                .iter()
                .filter_map(Value::as_str)
                .map(|id| format!("skill:{id}"))
                .collect();
            self.authorize_configure_material(None, Some(&sources))?;
        }
        Ok(())
    }

    /// 一次 `configure` 裁决:描述里只带本次被选中的模型或材料来源。
    fn authorize_configure_material(
        &self,
        model: Option<&str>,
        sources: Option<&[String]>,
    ) -> Result<()> {
        let mut access = json!({
            "action": "configure",
            "channel": self.channel().name(),
            "sessionId": self.session_id(),
            "principal": self.principal(),
        });
        if let Some(model) = model {
            access["model"] = json!(model);
        }
        if let Some(sources) = sources {
            access["sources"] = json!(sources);
        }
        super::decide(self.authorize(), &access)
    }
}

impl SessionState {
    /// 当前 head 可见的稀疏显式层;没有记录时为 `{}`。
    ///
    /// 分支自己的记录优先(rebind 清空时只写它,不建节点);新分支还没有记录,
    /// 继承 head 祖先链上最后一次提交的那一层。
    pub(crate) fn explicit_layer(&self) -> Result<Value> {
        let records = self.journal.records();
        let branch = current_of(self)
            .and_then(|current| current.get("branchId"))
            .and_then(Value::as_str);
        let layer = match branch {
            Some(branch_id) => {
                let key = branch_explicit_id(branch_id);
                match records.get(&key) {
                    Some(layer) => layer.clone(),
                    None => {
                        let current = current_of(self).ok_or_else(corrupt)?;
                        let head = current_field(current, "head")?;
                        self.chained_explicit(branch_id, head)?
                    }
                }
            }
            None => records
                .get(EXPLICIT_KEY)
                .cloned()
                .unwrap_or_else(|| json!({})),
        };
        if !layer.is_object() {
            return Err(corrupt());
        }
        Ok(layer)
    }

    /// head 祖先链上最后一次提交的显式层;链上没有记录时为 `{}`。
    fn chained_explicit(&self, branch_id: &str, head: &str) -> Result<Value> {
        let index = timeline::checked_timeline(self.journal.records())?;
        let resolved =
            timeline::visible(&index, Some(branch_id), Some(head))?.ok_or_else(corrupt)?;
        let found = self
            .journal
            .snapshot(resolved.seqs.as_ref(), None)
            .get(EXPLICIT_KEY)
            .cloned()
            .unwrap_or_else(|| json!({}));
        if !found.is_object() {
            return Err(corrupt());
        }
        Ok(found)
    }

    /// 把分支自己的显式层抄进下一批业务提交。
    ///
    /// configure 已经把该层写在自己的节点上;rebind 的清空不是节点,于是由
    /// 下一批业务提交承载,之后从那个节点分叉的分支才继承这次清空。没有分支
    /// 的 kind、已经写本记录的批次,以及两层一致的批次都原样返回。
    pub(crate) fn carry_explicit_layer(&self, changes: &[Value]) -> Result<Vec<Value>> {
        if !matches!(self.kind, SessionKind::Interactive | SessionKind::Workflow) {
            return Ok(changes.to_vec());
        }
        if changes
            .iter()
            .any(|change| change["id"].as_str() == Some(EXPLICIT_KEY))
        {
            return Ok(changes.to_vec());
        }
        let Some(current) = current_of(self) else {
            return Ok(changes.to_vec());
        };
        let branch_id = current_field(current, "branchId")?;
        let head = current_field(current, "head")?;
        let key = branch_explicit_id(branch_id);
        let Some(layer) = self.journal.records().get(&key).cloned() else {
            return Ok(changes.to_vec());
        };
        if !layer.is_object() {
            return Err(corrupt());
        }
        if layer == self.chained_explicit(branch_id, head)? {
            return Ok(changes.to_vec());
        }
        let mut carried = changes.to_vec();
        carried.push(change(EXPLICIT_KEY.to_owned(), layer));
        Ok(carried)
    }

    /// 清空非空显式层的日志变更;已经是空的则没有变更。
    ///
    /// 清空必须同时落到全局键与该分支自己的记录上:前者让祖先读取回到宿主
    /// 默认,后者让当前分支不再保留旧选择。
    pub(crate) fn explicit_reset_changes(&self) -> Result<Vec<Value>> {
        let layer = self.explicit_layer()?;
        if layer.as_object().is_some_and(Map::is_empty) {
            return Ok(Vec::new());
        }
        let mut changes = vec![change(EXPLICIT_KEY.to_owned(), json!({}))];
        if let Some(current) = current_of(self) {
            changes.push(change(
                branch_explicit_id(current_field(current, "branchId")?),
                json!({}),
            ));
        }
        Ok(changes)
    }
}

/// 视图体:调用方拥有 `read` 裁决(configure 的返回值复用同一投影)。
fn configuration_view(state: &SessionState, session_id: &str) -> Result<Value> {
    let (options, defaults) = surface(state)?;
    let mut view = Map::new();
    view.insert("sessionId".to_owned(), json!(session_id));
    view.insert("commitSeq".to_owned(), json!(state.journal.seq()));
    if let Some(branch_id) = current_of(state).and_then(|current| current.get("branchId")) {
        if let Some(branch_id) = branch_id.as_str() {
            view.insert("branchId".to_owned(), json!(branch_id));
        }
    }
    view.insert("options".to_owned(), options);
    view.insert(
        "values".to_owned(),
        project_values(&defaults, &state.explicit_layer()?)?,
    );
    Ok(Value::Object(view))
}

/// 创建批写下的 `{options, values}` 快照;没有该字段时两个空对象。
pub(super) fn surface(state: &SessionState) -> Result<(Value, Value)> {
    let stored = state
        .journal
        .records()
        .get("session")
        .and_then(|record| record.get(SNAPSHOT_FIELD));
    let Some(stored) = stored else {
        return Ok((json!({}), json!({})));
    };
    let Some(stored) = stored.as_object().filter(|stored| {
        stored.get("options").is_some_and(Value::is_object)
            && stored.get("values").is_some_and(Value::is_object)
    }) else {
        return Err(corrupt());
    };
    Ok((clone(&stored["options"]), clone(&stored["values"])))
}

/// 提交锁内的 head 复查:授权期间分支头动过就拒绝这一批。
///
/// 没有分支的 kind 没有 head 可复查:追加本身就在同一把锁内串行。
fn recheck_head(state: &SessionState, captured: Option<&(String, String)>) -> Result<()> {
    let Some((branch_id, head)) = captured else {
        return Ok(());
    };
    let Some(current) = current_of(state) else {
        return Err(Error::new("stale-branch", 409));
    };
    let (Ok(branch), Ok(observed)) = (
        current_field(current, "branchId"),
        current_field(current, "head"),
    ) else {
        return Err(Error::new("stale-branch", 409));
    };
    if branch == branch_id.as_str() && observed == head.as_str() {
        Ok(())
    } else {
        Err(Error::new("stale-branch", 409))
    }
}

/// 已提交的 `current` 标记;没有时间线记录的 session(分支之前)没有。
fn current_of(state: &SessionState) -> Option<&Map<String, Value>> {
    state
        .journal
        .records()
        .get(timeline::CURRENT_KEY)
        .and_then(Value::as_object)
}

fn current_field<'a>(current: &'a Map<String, Value>, field: &str) -> Result<&'a str> {
    current
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(corrupt)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

fn bound_providers<'a>(
    channel_provider: &'a Value,
    registration: &'a Registration,
) -> impl Iterator<Item = &'a Value> {
    std::iter::once(channel_provider)
        .chain(
            registration
                .configurations
                .iter()
                .map(|resolved| &resolved.provider),
        )
        .chain(
            registration
                .delegation
                .iter()
                .flat_map(|binding| binding.targets.iter().map(|target| &target.provider)),
        )
}

/// 收一份 provider 声明的全部模型条目。
fn absorb(models: &mut BTreeMap<String, Value>, provider: &Value) {
    let Some(id) = provider.get("id").and_then(Value::as_str) else {
        return;
    };
    let Some(entries) = provider.get("models").and_then(Value::as_array) else {
        return;
    };
    for entry in entries {
        if let Some(model) = entry.get("id").and_then(Value::as_str) {
            models.insert(format!("{id}/{model}"), entry.clone());
        }
    }
}
