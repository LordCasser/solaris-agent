//! 公开配置面:声明冻结与显式层校验/投影。
//!
//! 两个方向共用同一份规则,对齐根合同
//! [session-configuration](../../../openspec/specs/session-configuration/spec.md):
//!
//! - [`freeze_surface`] 在装配期把 channel 的可选 `configuration` 声明变成
//!   公开快照 `{options, values}`:`options` 只留可公开的选择面(指令预设仅
//!   `{label}`、knowledge 仅 ID),`values` 是该 channel 的宿主默认(各开放字段
//!   的上限)。私有指令正文与 knowledge 目录不进快照,声明对象交给 session 后
//!   不再被读取。`tools` 选项与默认按**有效工具面**投影:声明期只能按该
//!   conversation 自己的声明校验,装配期由调用方传入每个选择器真正拥有的
//!   用户工具名(见 [`freeze_surface`] 的 `effective`)。
//! - [`accept_explicit`] 校验调用方提交的**完整替换**,产出稀疏显式层(只存被选
//!   字段);[`project_values`] 再用它覆盖创建快照的宿主默认,得到公开视图的
//!   `values`。
//!
//! 本模块是纯声明层:不读文件、不查模型授权、不接触 session 状态。目录扫描
//! 在 session 初始化,输入接纳时的选择冻结在 session。这里只记下目录与
//! `ids` 是否省略。

use std::collections::{BTreeMap, HashSet};

use serde_json::{Map, Value, json};

use super::Channel;
use super::provider::{SAFE_INTEGER, split_model};
use crate::errors::{Error, Result};
use crate::util::clone;

/// 公开配置面声明的顶层字段。
const SURFACE_FIELDS: [&str; 5] = [
    "conversations",
    "limits",
    "delegation",
    "knowledge",
    "discoverableSkills",
];
/// 一个 conversation 选择可开放的字段。
const CONVERSATION_FIELDS: [&str; 4] = ["instructions", "model", "maxOutputTokens", "tools"];
/// 委派选择可开放的字段。
const DELEGATION_FIELDS: [&str; 3] = ["maxGeneration", "maxChildren", "targets"];
/// knowledge 声明的字段:目录是宿主私有,`ids` 是公开选择。
const KNOWLEDGE_FIELDS: [&str; 2] = ["directory", "ids"];
/// discoverableSkills 声明的字段:目录、元数据与预算均不进公开配置视图。
const DISCOVERABLE_FIELDS: [&str; 3] = ["directory", "entries", "catalogBudgetTokens"];
/// 单条可发现技能元数据的精确字段集合。
const DISCOVERABLE_ENTRY_FIELDS: [&str; 3] = ["id", "description", "whenToUse"];
/// 可发现技能目录默认 token 预算。
pub(crate) const DEFAULT_CATALOG_BUDGET: u64 = 512;

/// 宿主声明的一条可发现技能元数据(私有快照保存,不进公开配置)。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoverableSkillEntry {
    pub id: String,
    pub description: String,
    pub when_to_use: String,
}

/// session 初始化记录里保存公开快照 `{options, values}` 的字段名。
///
/// 与稀疏显式层的 [`EXPLICIT_KEY`] 取值相同,但一个是记录内的字段、一个是
/// 日志按键;两者不要互换。
pub(crate) const SNAPSHOT_FIELD: &str = "configuration";

/// 稀疏显式层的日志记录 id。
///
/// 公开视图是派生结果:缺省字段从创建快照补齐,这条记录既不含补齐后的视图,
/// 也不含原始声明。有分支的 session 另在 `configuration:<branchId>` 保留该分支
/// 的当前层,rebind 因此能清空它而不移动分支头;祖先读取仍走本键,它的提交序号
/// 就是承载它的那个时间线节点。
pub(crate) const EXPLICIT_KEY: &str = "configuration";

/// 一个分支自己的当前显式层记录 id。
pub(crate) fn branch_explicit_id(branch_id: &str) -> String {
    format!("{EXPLICIT_KEY}:{branch_id}")
}

fn invalid() -> Error {
    Error::new("invalid-configuration", 400)
}

/// 一个安全整数且不低于 `floor`;JSON 布尔与浮点不是整数。
fn safe_integer(value: &Value, floor: u64) -> Option<u64> {
    value
        .as_u64()
        .filter(|number| floor <= *number && *number <= SAFE_INTEGER)
}

fn object(value: &Value) -> Result<&Map<String, Value>> {
    value.as_object().ok_or_else(invalid)
}

/// 一个 conversation 选择位置能收紧的工具面。
///
/// 三种状态各自决定 `tools` 选项的命运:本位置没有用户工具时打开它是声明
/// 错误;省略 `tools` 的声明要等装配才知道继承面,声明期先不投影该选项;
/// 已知名单则按它校验并投影。
enum ToolFace {
    /// 本位置没有用户工具(generation):打开 `tools` 是声明错误。
    Absent,
    /// 省略 `tools` 的声明:继承面由装配解析,声明期不投影 `tools` 选项。
    Deferred,
    /// 一份可收紧的名字列表。
    Names(Vec<String>),
}

/// 一个已解析 conversation 真正拥有的用户工具名,按配置选择器索引。
///
/// `main` 是 interactive channel 已解析的工具,workflow/loop 的命名配置与
/// `delegate:<target>` 是各自绑定的工具面。装配在绑定解析后按这份事实重建
/// 公开面的 `tools` 选项;声明期没有它,只能看各 conversation 自己的声明。
pub(crate) type ToolFaces = BTreeMap<String, Vec<String>>;

/// 一份 conversation 选择位置的宿主侧事实。
///
/// `output_cap` 是该位置采样声明的输出上限(未声明则这个字段不可开放),
/// `tools` 是该位置可收紧的普通工具面。
struct Position {
    model: String,
    output_cap: Option<u64>,
    tools: ToolFace,
}

impl Position {
    fn new(model: &str, output_cap: Option<u64>, tools: ToolFace) -> Self {
        Self {
            model: model.to_owned(),
            output_cap,
            tools,
        }
    }
}

/// 一个 workflow/loop 命名配置或委派目标的公开位置。
///
/// 省略 `tools` 的声明要到装配才继承一个当时未知的面(声明期 [`ToolFace::Deferred`]);
/// 显式空集合与显式名单此时就能按自身声明校验。装配期传入该选择器的有效面后,
/// 三个状态都由 [`tool_face`] 解析。
fn position_over(
    effective: Option<&ToolFaces>,
    selector: &str,
    configuration: &super::WorkflowConfiguration,
) -> Position {
    let declared = match configuration.tools.as_deref() {
        None => ToolFace::Deferred,
        Some(names) => ToolFace::Names(names.to_vec()),
    };
    Position::new(
        &configuration.model,
        configuration.max_output_tokens,
        tool_face(effective, selector, declared),
    )
}

/// 一个选择器在装配后的有效面;没有有效面表时保留声明期的判断。
///
/// 表里查不到该选择器(例如 generation 从不开放工具选择器)时保持
/// [`ToolFace::Deferred`]:不投影 `tools`,也就不会凭空放宽声明。
fn tool_face(effective: Option<&ToolFaces>, selector: &str, declared: ToolFace) -> ToolFace {
    let Some(effective) = effective else {
        return declared;
    };
    match effective.get(selector) {
        Some(names) => ToolFace::Names(names.clone()),
        None => ToolFace::Deferred,
    }
}

/// 一份声明可以点名的采样位置:kind 各自的固定位置加已声明的委派目标。
///
/// generation 用 `generate`,interactive 用 `main`,workflow/loop 用各自的命名
/// 配置;委派目标统一是 `delegate:<name>`。
fn positions(channel: &Channel, effective: Option<&ToolFaces>) -> BTreeMap<String, Position> {
    let mut positions = BTreeMap::new();
    match channel {
        Channel::Generation(declared) => {
            positions.insert(
                "generate".to_owned(),
                Position::new(
                    &declared.model,
                    declared.max_output_tokens,
                    ToolFace::Absent,
                ),
            );
        }
        Channel::Interactive(declared) => {
            positions.insert(
                "main".to_owned(),
                // 未声明工具上限的 channel 已有"没有用户工具"这一事实,所以这里
                // 是空列表而不是"不可开放":提交 `tools: []` 是合法的空收紧。
                Position::new(
                    &declared.model,
                    declared.max_output_tokens,
                    tool_face(
                        effective,
                        "main",
                        ToolFace::Names(declared.tools.clone().unwrap_or_default()),
                    ),
                ),
            );
        }
        Channel::Workflow(declared) => {
            for configuration in &declared.configurations {
                positions.insert(
                    configuration.name.clone(),
                    position_over(effective, &configuration.name, configuration),
                );
            }
        }
        Channel::Loop(declared) => {
            for configuration in &declared.configurations {
                positions.insert(
                    configuration.name.clone(),
                    position_over(effective, &configuration.name, configuration),
                );
            }
        }
    }
    if let Some(delegation) = channel.delegation() {
        for target in &delegation.targets {
            let selector = format!("delegate:{}", target.name);
            positions.insert(
                selector.clone(),
                position_over(effective, &selector, target),
            );
        }
    }
    positions
}

/// 本 kind 实际声明了的每输入预算上限。
///
/// 声明名不在表里(包括本 kind 根本没有该字段、或声明里省略了该上限)就是
/// 不能被开放的字段,一律 `invalid-configuration`。
fn limits(channel: &Channel) -> BTreeMap<&'static str, u64> {
    let mut limits = BTreeMap::new();
    match channel {
        Channel::Generation(declared) => {
            limits.extend(declared.timeout_ms.map(|value| ("timeoutMs", value)));
        }
        Channel::Interactive(declared) => {
            limits.extend(declared.timeout_ms.map(|value| ("timeoutMs", value)));
            limits.extend(
                declared
                    .max_model_calls
                    .map(|value| ("maxModelCalls", value)),
            );
            limits.extend(declared.max_tool_calls.map(|value| ("maxToolCalls", value)));
        }
        Channel::Workflow(declared) => {
            limits.extend(declared.timeout_ms.map(|value| ("timeoutMs", value)));
            limits.extend(
                declared
                    .max_model_calls
                    .map(|value| ("maxModelCalls", value)),
            );
            limits.extend(declared.max_tool_calls.map(|value| ("maxToolCalls", value)));
        }
        Channel::Loop(declared) => {
            limits.extend(declared.timeout_ms.map(|value| ("timeoutMs", value)));
            limits.extend(
                declared
                    .max_model_calls
                    .map(|value| ("maxModelCalls", value)),
            );
            limits.extend(declared.max_tool_calls.map(|value| ("maxToolCalls", value)));
        }
    }
    limits
}

/// 冻结一个含两端的整数范围,其最大值必须就是宿主上限。
///
/// 冻结出的缺省值正是那个上限,所以范围必须容纳它;与"最大值不得超过宿主
/// 上限"合起来,最大值只能等于宿主值,最小值落在它或以下。
fn bounds(value: &Value, floor: u64, ceiling: u64) -> Result<Value> {
    let declared = object(value)?;
    if declared.len() != 2 || !declared.contains_key("min") || !declared.contains_key("max") {
        return Err(invalid());
    }
    let low = safe_integer(&declared["min"], floor).ok_or_else(invalid)?;
    let high = safe_integer(&declared["max"], floor).ok_or_else(invalid)?;
    if low > ceiling || high != ceiling {
        return Err(invalid());
    }
    Ok(json!({"min": low, "max": high}))
}

/// 冻结一份仍包含宿主模型的非空精确模型列表。
fn model_list(value: &Value, host: &str) -> Result<Vec<String>> {
    let Some(declared) = value.as_array().filter(|declared| !declared.is_empty()) else {
        return Err(invalid());
    };
    let mut models = Vec::with_capacity(declared.len());
    for model in declared {
        let Some(model) = model.as_str() else {
            return Err(invalid());
        };
        split_model(model).map_err(|_| invalid())?;
        models.push(model.to_owned());
    }
    if models.iter().collect::<HashSet<_>>().len() != models.len()
        || !models.iter().any(|model| model == host)
    {
        return Err(invalid());
    }
    Ok(models)
}

/// 冻结一份名字列表:逐项是唯一非空字符串,保持提交顺序。
fn names(value: &Value) -> Result<Vec<String>> {
    let Some(declared) = value.as_array() else {
        return Err(invalid());
    };
    let mut names = Vec::with_capacity(declared.len());
    for name in declared {
        let Some(name) = name.as_str().filter(|name| !name.is_empty()) else {
            return Err(invalid());
        };
        names.push(name.to_owned());
    }
    if names.iter().collect::<HashSet<_>>().len() != names.len() {
        return Err(invalid());
    }
    Ok(names)
}

/// 冻结宿主名单的一个唯一子集,并保持提交顺序。
fn name_list(value: &Value, allowed: &[String]) -> Result<Vec<String>> {
    let names = names(value)?;
    if !names
        .iter()
        .all(|name| allowed.iter().any(|candidate| candidate == name))
    {
        return Err(invalid());
    }
    Ok(names)
}

/// 公开 `tools` 选项打开的名字,不超出该位置的面。
///
/// 声明期的面就是该 conversation 自己的声明上限,面外名字是声明错误;装配后的
/// 面是它真正拥有的工具——注册面与 channel 上限已经收窄了声明——所以宿主声明
/// 的名字只保留仍在面内的那些,而不是把整份声明判成错误。
fn tool_option(value: &Value, face: &[String], assembled: bool) -> Result<Vec<String>> {
    if !assembled {
        return name_list(value, face);
    }
    let mut opened = names(value)?;
    opened.retain(|name| face.iter().any(|candidate| candidate == name));
    Ok(opened)
}

/// 把命名指令预设投影成 `{label}`:正文不离开声明层。
fn instructions(value: &Value) -> Result<Map<String, Value>> {
    let declared = object(value)?;
    if declared.is_empty() {
        return Err(invalid());
    }
    let mut projected = Map::new();
    for (preset_id, preset) in declared {
        if preset_id.is_empty() {
            return Err(invalid());
        }
        let preset = object(preset)?;
        if !preset
            .keys()
            .all(|key| matches!(key.as_str(), "label" | "value"))
            || !preset.get("value").is_some_and(Value::is_string)
        {
            return Err(invalid());
        }
        let label = match preset.get("label") {
            None => preset_id.clone(),
            Some(label) => label.as_str().ok_or_else(invalid)?.to_owned(),
        };
        projected.insert(preset_id.clone(), json!({"label": label}));
    }
    Ok(projected)
}

/// knowledge 只公开可选 ID 数组;目录是宿主私有。
///
/// 这些 ID 是否存在由新 session 初始化时的一次目录扫描决定,不在这里检查。
/// 省略 `ids` 先冻结空的公开目录,扫描再用实际发现的 id 替换 session 记录里
/// 的那一份;指定的列表原样留下,不在声明期扩入未声明文件。
fn knowledge(value: &Value) -> Result<(Vec<String>, Vec<String>)> {
    let declared = object(value)?;
    if !declared
        .keys()
        .all(|key| KNOWLEDGE_FIELDS.contains(&key.as_str()))
    {
        return Err(invalid());
    }
    if !declared
        .get("directory")
        .and_then(Value::as_str)
        .is_some_and(|directory| !directory.is_empty())
    {
        return Err(invalid());
    }
    let identifiers = match declared.get("ids") {
        None => Vec::new(),
        Some(ids) => {
            let ids = ids.as_array().ok_or_else(invalid)?;
            let mut identifiers = Vec::with_capacity(ids.len());
            for id in ids {
                identifiers.push(
                    id.as_str()
                        .filter(|id| !id.is_empty())
                        .ok_or_else(invalid)?
                        .to_owned(),
                );
            }
            if identifiers.iter().collect::<HashSet<_>>().len() != identifiers.len() {
                return Err(invalid());
            }
            identifiers
        }
    };
    Ok((identifiers, Vec::new()))
}

/// 冻结一份 conversation 选择表:选择器必须映到一个真实采样位置。
fn conversations(
    channel: &Channel,
    declared: &Value,
    effective: Option<&ToolFaces>,
) -> Result<(Map<String, Value>, Map<String, Value>)> {
    let declared = object(declared)?;
    let positions = positions(channel, effective);
    if !declared
        .keys()
        .all(|selector| positions.contains_key(selector))
    {
        return Err(invalid());
    }
    let mut options = Map::new();
    let mut values = Map::new();
    for (selector, choice) in declared {
        let choice = object(choice)?;
        if !choice
            .keys()
            .all(|key| CONVERSATION_FIELDS.contains(&key.as_str()))
        {
            return Err(invalid());
        }
        let position = &positions[selector];
        let mut projected = Map::new();
        let mut selected = Map::new();
        if let Some(declared) = choice.get("instructions") {
            projected.insert(
                "instructions".to_owned(),
                Value::Object(instructions(declared)?),
            );
        }
        if let Some(declared) = choice.get("model") {
            projected.insert(
                "model".to_owned(),
                json!(model_list(declared, &position.model)?),
            );
            selected.insert("model".to_owned(), json!(position.model));
        }
        if let Some(declared) = choice.get("maxOutputTokens") {
            let ceiling = position.output_cap.ok_or_else(invalid)?;
            projected.insert("maxOutputTokens".to_owned(), bounds(declared, 1, ceiling)?);
            selected.insert("maxOutputTokens".to_owned(), json!(ceiling));
        }
        if let Some(declared) = choice.get("tools") {
            match &position.tools {
                ToolFace::Absent => return Err(invalid()),
                // 继承面未知:声明期不投影,装配后按有效面重建这一节。
                ToolFace::Deferred => {}
                ToolFace::Names(face) => {
                    projected.insert(
                        "tools".to_owned(),
                        json!(tool_option(declared, face, effective.is_some())?),
                    );
                    // 省略选择时的缺省就是该位置的有效面:它已是由注册面与
                    // channel 上限求交后的上限,不会再超出宿主意图。
                    selected.insert("tools".to_owned(), json!(face));
                }
            }
        }
        if !projected.is_empty() {
            options.insert(selector.clone(), Value::Object(projected));
            values.insert(selector.clone(), Value::Object(selected));
        }
    }
    Ok((options, values))
}

/// 冻结一份每输入预算选择:范围的最大值必须就是宿主上限。
fn limit_options(
    channel: &Channel,
    declared: &Value,
) -> Result<(Map<String, Value>, Map<String, Value>)> {
    let declared = object(declared)?;
    let ceilings = limits(channel);
    let mut options = Map::new();
    let mut values = Map::new();
    for (name, declared) in declared {
        let ceiling = ceilings.get(name.as_str()).copied().ok_or_else(invalid)?;
        options.insert(name.clone(), bounds(declared, 1, ceiling)?);
        values.insert(name.clone(), json!(ceiling));
    }
    Ok((options, values))
}

/// 冻结一份委派限制选择;没有委派声明的 channel 不开放这些字段。
fn delegation_options(
    channel: &Channel,
    declared: &Value,
) -> Result<(Map<String, Value>, Map<String, Value>)> {
    let delegation = channel.delegation().ok_or_else(invalid)?;
    let declared = object(declared)?;
    if !declared
        .keys()
        .all(|key| DELEGATION_FIELDS.contains(&key.as_str()))
    {
        return Err(invalid());
    }
    let mut options = Map::new();
    let mut values = Map::new();
    if let Some(declared) = declared.get("maxGeneration") {
        options.insert(
            "maxGeneration".to_owned(),
            bounds(declared, 0, delegation.max_generation)?,
        );
        values.insert("maxGeneration".to_owned(), json!(delegation.max_generation));
    }
    if let Some(declared) = declared.get("maxChildren") {
        options.insert(
            "maxChildren".to_owned(),
            bounds(declared, 1, delegation.max_children)?,
        );
        values.insert("maxChildren".to_owned(), json!(delegation.max_children));
    }
    if let Some(declared) = declared.get("targets") {
        let names: Vec<String> = delegation
            .targets
            .iter()
            .map(|target| target.name.clone())
            .collect();
        options.insert("targets".to_owned(), json!(name_list(declared, &names)?));
        values.insert("targets".to_owned(), json!(names));
    }
    Ok((options, values))
}

/// 冻结后的公开快照形状:只有 `options` 与 `values`,两节都只含公开面字段,
/// 且两边的节集合一致。
///
/// 装配期会对同一份 channel 再跑一次 `define_channel`,所以冻结必须对自己
/// 的输出幂等:第二次拿到的是快照,不是声明。这两个键不是任何合法的声明
/// 字段,重冻结因此不会把一份真实声明误认成快照。
fn frozen_snapshot(declaration: &Map<String, Value>) -> bool {
    if declaration.len() != 2
        || !declaration.contains_key("options")
        || !declaration.contains_key("values")
    {
        return false;
    }
    let (Some(options), Some(values)) = (
        declaration["options"].as_object(),
        declaration["values"].as_object(),
    ) else {
        return false;
    };
    let known = |key: &String| SURFACE_FIELDS.contains(&key.as_str());
    options.keys().all(known) && values.keys().all(known) && options.keys().eq(values.keys())
}

/// 校验一份公开配置面声明并冻结成 `{options, values}` 快照。
///
/// `None` 表示本 channel 不开放配置。形状、未知字段、未声明选择器,以及容纳
/// 不下宿主默认值的范围都是 `invalid-configuration`。返回值不与调用方的对象
/// 共享任何内容。装配期传入的已冻结快照原样通过(见 [`frozen_snapshot`])。
///
/// `effective` 是装配期每个选择器真正拥有的用户工具名(见 [`ToolFaces`])。
/// 没有它——声明期的那次调用——位置只有自己的声明:省略 `tools` 的
/// conversation 不投影该选项,显式名单按自身声明校验。传入后,`tools` 选项只留
/// 仍在面内且宿主声明过的名字,而宿主默认就是该面本身:一个省略 `tools` 的
/// conversation 因此也能开放选择,PUT 选中面外的名字仍是
/// `invalid-configuration`。其余选项与声明期的结果一致。
pub(crate) fn freeze_surface(
    channel: &Channel,
    declaration: Option<Value>,
    effective: Option<&ToolFaces>,
) -> Result<Option<Value>> {
    let Some(declaration) = declaration else {
        return Ok(None);
    };
    let declared = object(&declaration)?;
    if frozen_snapshot(declared) {
        return Ok(Some(declaration));
    }
    if !declared
        .keys()
        .all(|key| SURFACE_FIELDS.contains(&key.as_str()))
    {
        return Err(invalid());
    }
    let mut options = Map::new();
    let mut values = Map::new();
    if let Some(declared) = declared.get("conversations") {
        let (projected, selected) = conversations(channel, declared, effective)?;
        if !projected.is_empty() {
            options.insert("conversations".to_owned(), Value::Object(projected));
            values.insert("conversations".to_owned(), Value::Object(selected));
        }
    }
    if let Some(declared) = declared.get("limits") {
        let (projected, selected) = limit_options(channel, declared)?;
        if !projected.is_empty() {
            options.insert("limits".to_owned(), Value::Object(projected));
            values.insert("limits".to_owned(), Value::Object(selected));
        }
    }
    if let Some(declared) = declared.get("delegation") {
        let (projected, selected) = delegation_options(channel, declared)?;
        if !projected.is_empty() {
            options.insert("delegation".to_owned(), Value::Object(projected));
            values.insert("delegation".to_owned(), Value::Object(selected));
        }
    }
    if let Some(declared) = declared.get("knowledge") {
        let (ids, empty) = knowledge(declared)?;
        options.insert("knowledge".to_owned(), json!(ids));
        values.insert("knowledge".to_owned(), json!(empty));
    }
    if declared.contains_key("discoverableSkills") {
        let Some((_, entries, _)) = capture_discoverable(declared)? else {
            return Err(invalid());
        };
        let ids: Vec<String> = entries.into_iter().map(|entry| entry.id).collect();
        options.insert("discoverableSkills".to_owned(), json!(ids));
        values.insert("discoverableSkills".to_owned(), json!(ids));
    }
    Ok(Some(json!({
        "options": Value::Object(options),
        "values": Value::Object(values),
    })))
}

// 冻结请求暂不预留额外 headroom(见 `core/model` 的上下文预算)。
const HEADROOM_TOKENS: u64 = 0;

/// 声明期捕获的私有指令预设正文,按选择器与预设 id 索引。
///
/// 公开快照只留预设 `{label}`,所以这份表不进 `configuration` 记录、不进日志,
/// 也不出现在 Debug 输出里。`define_*_channel` 在冻结前从原始声明填一次,之后
/// 只读;派发时按输入已固定的预设 id 取正文(`core/model/selection`)。
#[derive(Clone, Default)]
pub struct InstructionPresets(BTreeMap<String, BTreeMap<String, String>>);

impl InstructionPresets {
    /// 一个选择器下某个预设的正文;未声明时为 `None`。
    pub(crate) fn text(&self, selector: &str, preset: &str) -> Option<&str> {
        self.0.get(selector)?.get(preset).map(String::as_str)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl std::fmt::Debug for InstructionPresets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstructionPresets")
            .field("selectors", &self.0.len())
            .finish()
    }
}

/// 公开配置面声明的原始副本,供装配后按有效工具面重建公开面。
///
/// 冻结后的快照只留公开字段,重建却需要宿主声明原样:哪些选择器打开了
/// `tools`、开的是哪些名字。这份副本含私有指令正文与 skills 目录,所以不进
/// session 记录、不进日志,Debug 也不打印内容。
#[derive(Clone, Default)]
pub struct ConfigurationDeclaration(Option<Value>);

impl ConfigurationDeclaration {
    /// 宿主声明的原文;未声明配置时为 `None`。
    pub(crate) fn get(&self) -> Option<&Value> {
        self.0.as_ref()
    }

    /// 记录本次拿到的声明原文。
    ///
    /// 装配期会对同一份 channel 再跑一次工厂,那时 `configuration` 里已经是
    /// 冻结快照——它不是声明,保留首次捕获的那一份;拿到真实声明则替换,
    /// 通道随后不再声明配置时一并清掉。
    pub(crate) fn adopt(&mut self, declaration: Option<&Value>) {
        match declaration {
            None => self.0 = None,
            Some(frozen) if frozen.as_object().is_some_and(frozen_snapshot) => {}
            Some(declared) => self.0 = Some(declared.clone()),
        }
    }
}

impl std::fmt::Debug for ConfigurationDeclaration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConfigurationDeclaration")
    }
}

/// 从一份原始声明取出各选择器的预设正文。
///
/// 已冻结快照(只有 `{label}`)与未声明预设的声明都得到空表:装配期会对同一份
/// channel 再跑一次工厂,那时正文已经不在手里,调用方据此保留首次捕获的表。
pub(crate) fn capture_instruction_presets(declaration: Option<&Value>) -> InstructionPresets {
    let mut captured = BTreeMap::new();
    let Some(conversations) = declaration
        .and_then(Value::as_object)
        .and_then(|declaration| declaration.get("conversations"))
        .and_then(Value::as_object)
    else {
        return InstructionPresets(captured);
    };
    for (selector, choice) in conversations {
        let Some(presets) = choice.get("instructions").and_then(Value::as_object) else {
            continue;
        };
        let texts: BTreeMap<String, String> = presets
            .iter()
            .filter_map(|(preset, declared)| {
                declared
                    .get("value")
                    .and_then(Value::as_str)
                    .map(|value| (preset.clone(), value.to_owned()))
            })
            .collect();
        if !texts.is_empty() {
            captured.insert(selector.clone(), texts);
        }
    }
    InstructionPresets(captured)
}

/// 声明期留下的 skills 目录与可发现目录声明。`ids == None` 表示省略,初始化时打开发现到的全部 id。
///
/// 公开快照与 Debug 都不带目录、元数据或预算。再次冻结已经去掉私有字段的快照时,
/// 调用方保留第一次捕获的值,不把这份记录清掉。
#[derive(Clone, Default)]
pub struct KnowledgeCapture {
    pub directory: Option<String>,
    pub ids: Option<Vec<String>>,
    pub discoverable_directory: Option<String>,
    pub discoverable_entries: Option<Vec<DiscoverableSkillEntry>>,
    pub catalog_budget_tokens: Option<u64>,
}

impl std::fmt::Debug for KnowledgeCapture {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("KnowledgeCapture")
    }
}

/// 校验并捕获一份 `discoverableSkills` 声明。不扫描磁盘。
fn capture_discoverable(
    declaration: &Map<String, Value>,
) -> Result<Option<(Option<String>, Vec<DiscoverableSkillEntry>, u64)>> {
    let Some(declared) = declaration.get("discoverableSkills") else {
        return Ok(None);
    };
    let declared = object(declared)?;
    if !declared
        .keys()
        .all(|key| DISCOVERABLE_FIELDS.contains(&key.as_str()))
        || !declared.contains_key("entries")
    {
        return Err(invalid());
    }
    let has_knowledge = declaration.contains_key("knowledge");
    let directory = if has_knowledge {
        if declared.contains_key("directory") {
            return Err(invalid());
        }
        None
    } else {
        let dir = declared
            .get("directory")
            .and_then(Value::as_str)
            .filter(|dir| !dir.is_empty())
            .ok_or_else(invalid)?;
        Some(dir.to_owned())
    };
    let raw_entries = declared["entries"].as_array().ok_or_else(invalid)?;
    let mut entries = Vec::with_capacity(raw_entries.len());
    let mut seen = HashSet::with_capacity(raw_entries.len());
    for item in raw_entries {
        let fields = object(item)?;
        if fields.len() != DISCOVERABLE_ENTRY_FIELDS.len()
            || !DISCOVERABLE_ENTRY_FIELDS
                .iter()
                .all(|key| fields.contains_key(*key))
        {
            return Err(invalid());
        }
        let id = required_text(&fields["id"])?;
        let description = required_text(&fields["description"])?;
        let when_to_use = required_text(&fields["whenToUse"])?;
        if !seen.insert(id.clone()) {
            return Err(invalid());
        }
        entries.push(DiscoverableSkillEntry {
            id,
            description,
            when_to_use,
        });
    }
    let catalog_budget_tokens = match declared.get("catalogBudgetTokens") {
        None => DEFAULT_CATALOG_BUDGET,
        Some(budget) => safe_integer(budget, 1).ok_or_else(invalid)?,
    };
    Ok(Some((directory, entries, catalog_budget_tokens)))
}

fn required_text(value: &Value) -> Result<String> {
    let text = value.as_str().ok_or_else(invalid)?;
    if text.trim().is_empty() {
        return Err(invalid());
    }
    Ok(text.to_owned())
}

/// 从原始声明取出目录、`ids` 以及可发现技能声明。不读目录。
pub(crate) fn capture_knowledge(declaration: Option<&Value>) -> KnowledgeCapture {
    let Some(declared) = declaration.and_then(Value::as_object) else {
        return KnowledgeCapture::default();
    };
    let (directory, ids) = match declared.get("knowledge").and_then(Value::as_object) {
        Some(knowledge) => match knowledge
            .get("directory")
            .and_then(Value::as_str)
            .filter(|directory| !directory.is_empty())
        {
            Some(directory) => {
                let ids = match knowledge.get("ids") {
                    None => None,
                    Some(Value::Array(items)) => Some(
                        items
                            .iter()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect(),
                    ),
                    Some(_) => None,
                };
                (Some(directory.to_owned()), ids)
            }
            None => (None, None),
        },
        None => (None, None),
    };
    let (discoverable_directory, discoverable_entries, catalog_budget_tokens) =
        match capture_discoverable(declared).ok().flatten() {
            Some((dir, entries, budget)) => (dir, Some(entries), Some(budget)),
            None => (None, None, None),
        };
    KnowledgeCapture {
        directory,
        ids,
        discoverable_directory,
        discoverable_entries,
        catalog_budget_tokens,
    }
}

/// 只在这份声明仍带着私有技能声明时覆盖。已冻结快照没有这些私有字段,第二次装配必须留住首次捕获。
pub(crate) fn adopt_knowledge(slot: &mut KnowledgeCapture, declaration: Option<&Value>) {
    let captured = capture_knowledge(declaration);
    if captured.directory.is_some() || captured.discoverable_entries.is_some() {
        *slot = captured;
    }
}

/// 用一份部分选择覆盖创建快照的宿主默认。
///
/// 分节只往下合并一层(conversation 选择器或限额名);其他值(包括数组)整体
/// 替换默认值。返回值不与任一参数共享内容。
pub(crate) fn project_values(defaults: &Value, explicit: &Value) -> Result<Value> {
    let explicit = explicit.as_object().ok_or_else(corrupt)?;
    let mut merged = clone(defaults);
    let Some(object) = merged.as_object_mut() else {
        return Err(corrupt());
    };
    for (key, value) in explicit {
        let section = object.get(key).is_some_and(Value::is_object) && value.is_object();
        if !section {
            object.insert(key.clone(), clone(value));
            continue;
        }
        let Some(Value::Object(current)) = object.get_mut(key) else {
            unreachable!("checked immediately above");
        };
        for (name, selected) in value.as_object().expect("checked above") {
            let nested = current.get(name).is_some_and(Value::is_object) && selected.is_object();
            if !nested {
                current.insert(name.clone(), clone(selected));
                continue;
            }
            let Some(Value::Object(base)) = current.get(name) else {
                unreachable!("checked immediately above");
            };
            let mut fields = base.clone();
            for (field, value) in selected.as_object().expect("checked above") {
                fields.insert(field.clone(), clone(value));
            }
            current.insert(name.clone(), Value::Object(fields));
        }
    }
    Ok(merged)
}

/// 校验一份完整替换,产出可持久化的稀疏显式层。
///
/// 形状全部在这里决定:未知字段、`null`、重复数组项、类型、范围、未声明的
/// 选择器,以及落在范围内但放不进所选模型输出上限(或它的上下文窗口)的
/// 模型/输出组合都是 `invalid-configuration`,调用方据此零写入。`{}` 是空
/// 显式层,调用方存它来回到创建快照的宿主默认。返回值不与 `values` 共享内容。
///
/// `models` 是本次会话绑定位置上的模型目录条目(`provider/model` → 条目),
/// 供输出上限与上下文窗口检查使用。
pub(crate) fn accept_explicit(
    options: &Value,
    defaults: &Value,
    values: &Value,
    models: &BTreeMap<String, Value>,
) -> Result<Value> {
    let declared = object(values)?;
    no_null(values)?;
    if declared.is_empty() {
        return Ok(json!({}));
    }
    let options = object(options)?;
    if !declared.keys().all(|key| options.contains_key(key)) {
        return Err(invalid());
    }
    let mut explicit = Map::new();
    if let Some(declared) = declared.get("conversations") {
        explicit.insert(
            "conversations".to_owned(),
            Value::Object(explicit_conversations(
                declared,
                &options["conversations"],
                defaults,
                models,
            )?),
        );
    }
    if let Some(declared) = declared.get("limits") {
        explicit.insert(
            "limits".to_owned(),
            Value::Object(explicit_limits(declared, &options["limits"])?),
        );
    }
    if let Some(declared) = declared.get("delegation") {
        explicit.insert(
            "delegation".to_owned(),
            Value::Object(explicit_delegation(declared, &options["delegation"])?),
        );
    }
    if let Some(declared) = declared.get("knowledge") {
        explicit.insert(
            "knowledge".to_owned(),
            json!(unique_strings(declared, &options["knowledge"])?),
        );
    }
    // 成员资格只在 session 逐项核对 `read(skill:<id>)` 后再报告,防止无权主体探测隐藏 ID。
    if let Some(declared) = declared.get("discoverableSkills") {
        explicit.insert(
            "discoverableSkills".to_owned(),
            json!(exact_strings(declared)?),
        );
    }
    Ok(Value::Object(explicit))
}

fn exact_strings(value: &Value) -> Result<Vec<String>> {
    let Some(items) = value.as_array() else {
        return Err(invalid());
    };
    let mut names = Vec::with_capacity(items.len());
    for item in items {
        let Some(name) = item.as_str().filter(|name| !name.is_empty()) else {
            return Err(invalid());
        };
        names.push(name.to_owned());
    }
    if names.iter().collect::<HashSet<_>>().len() != names.len() {
        return Err(invalid());
    }
    Ok(names)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

/// 显式层不接受 `null`:省略字段才表示"用宿主默认"。
fn no_null(value: &Value) -> Result<()> {
    match value {
        Value::Null => Err(invalid()),
        Value::Array(items) => items.iter().try_for_each(no_null),
        Value::Object(fields) => fields.values().try_for_each(no_null),
        Value::Bool(_) | Value::Number(_) | Value::String(_) => Ok(()),
    }
}

fn ranged(value: &Value, declared: &Value) -> Result<u64> {
    let bounds = object(declared)?;
    let low = bounds.get("min").and_then(|low| safe_integer(low, 0));
    let high = bounds.get("max").and_then(|high| safe_integer(high, 0));
    let (Some(low), Some(high)) = (low, high) else {
        return Err(invalid());
    };
    let value = safe_integer(value, 0).ok_or_else(invalid)?;
    if value < low || value > high {
        return Err(invalid());
    }
    Ok(value)
}

fn unique_strings(value: &Value, allowed: &Value) -> Result<Vec<String>> {
    let Some(allowed) = allowed.as_array() else {
        return Err(invalid());
    };
    let Some(items) = value.as_array() else {
        return Err(invalid());
    };
    let mut names = Vec::with_capacity(items.len());
    for item in items {
        let Some(name) = item.as_str().filter(|name| !name.is_empty()) else {
            return Err(invalid());
        };
        if !allowed
            .iter()
            .any(|candidate| candidate.as_str() == Some(name))
        {
            return Err(invalid());
        }
        names.push(name.to_owned());
    }
    if names.iter().collect::<HashSet<_>>().len() != names.len() {
        return Err(invalid());
    }
    Ok(names)
}

fn explicit_conversations(
    declared: &Value,
    options: &Value,
    defaults: &Value,
    models: &BTreeMap<String, Value>,
) -> Result<Map<String, Value>> {
    let declared = declared.as_object().filter(|declared| !declared.is_empty());
    let options = options.as_object();
    let (Some(declared), Some(options)) = (declared, options) else {
        return Err(invalid());
    };
    if !declared
        .keys()
        .all(|selector| options.contains_key(selector))
    {
        return Err(invalid());
    }
    let mut selected = Map::new();
    for (selector, choice) in declared {
        selected.insert(
            selector.clone(),
            Value::Object(explicit_conversation(
                selector,
                choice,
                &options[selector],
                defaults,
                models,
            )?),
        );
    }
    Ok(selected)
}

fn explicit_conversation(
    selector: &str,
    choice: &Value,
    options: &Value,
    defaults: &Value,
    models: &BTreeMap<String, Value>,
) -> Result<Map<String, Value>> {
    let choice = choice.as_object().filter(|choice| !choice.is_empty());
    let options = options.as_object();
    let (Some(choice), Some(options)) = (choice, options) else {
        return Err(invalid());
    };
    if !choice.keys().all(|key| options.contains_key(key)) {
        return Err(invalid());
    }
    let mut stored = Map::new();
    if let Some(preset) = choice.get("instructions") {
        let preset = preset.as_str().ok_or_else(invalid)?;
        let presets = options["instructions"].as_object();
        if !presets.is_some_and(|presets| presets.contains_key(preset)) {
            return Err(invalid());
        }
        stored.insert("instructions".to_owned(), json!(preset));
    }
    if let Some(model) = choice.get("model") {
        let model = model.as_str().ok_or_else(invalid)?;
        let allowed = options["model"].as_array();
        if !allowed.is_some_and(|allowed| allowed.iter().any(|a| a.as_str() == Some(model))) {
            return Err(invalid());
        }
        stored.insert("model".to_owned(), json!(model));
    }
    if let Some(output) = choice.get("maxOutputTokens") {
        let output = ranged(output, &options["maxOutputTokens"])?;
        stored.insert("maxOutputTokens".to_owned(), json!(output));
    }
    if let Some(tools) = choice.get("tools") {
        let tools = unique_strings(tools, &options["tools"])?;
        stored.insert("tools".to_owned(), json!(tools));
    }
    if stored.contains_key("model") || stored.contains_key("maxOutputTokens") {
        fit_output(selector, &stored, defaults, models)?;
    }
    Ok(stored)
}

/// 拒绝落在范围内、但放不进所选模型输出上限或上下文窗口的组合。
///
/// 未选模型时取创建快照里该位置的默认模型;未选输出时取快照默认输出
/// (未开放该字段则取模型自身的输出上限)。
fn fit_output(
    selector: &str,
    stored: &Map<String, Value>,
    defaults: &Value,
    models: &BTreeMap<String, Value>,
) -> Result<()> {
    let current = |name: &str| {
        defaults
            .get("conversations")
            .and_then(|conversations| conversations.get(selector))
            .and_then(|chosen| chosen.get(name))
    };
    let model = match stored.get("model").and_then(Value::as_str) {
        Some(model) => model.to_owned(),
        None => match current("model").and_then(Value::as_str) {
            Some(model) => model.to_owned(),
            None => return Err(invalid()),
        },
    };
    let entry = models.get(&model).and_then(Value::as_object);
    let Some(entry) = entry else {
        return Err(invalid());
    };
    let output = match stored.get("maxOutputTokens").and_then(Value::as_u64) {
        Some(output) => output,
        None => match current("maxOutputTokens").and_then(|value| safe_integer(value, 1)) {
            Some(output) => output,
            None => entry
                .get("maxOutputTokens")
                .and_then(|limit| safe_integer(limit, 1))
                .ok_or_else(invalid)?,
        },
    };
    let limit = entry
        .get("maxOutputTokens")
        .and_then(|limit| safe_integer(limit, 1))
        .ok_or_else(invalid)?;
    if output > limit {
        return Err(invalid());
    }
    if let Some(context) = entry.get("contextTokens") {
        let context = safe_integer(context, 1).ok_or_else(invalid)?;
        if output + HEADROOM_TOKENS >= context {
            return Err(invalid());
        }
    }
    Ok(())
}

fn explicit_limits(declared: &Value, options: &Value) -> Result<Map<String, Value>> {
    let declared = declared.as_object().filter(|declared| !declared.is_empty());
    let options = options.as_object();
    let (Some(declared), Some(options)) = (declared, options) else {
        return Err(invalid());
    };
    let mut stored = Map::new();
    for (name, value) in declared {
        let bounds = options.get(name).ok_or_else(invalid)?;
        stored.insert(name.clone(), json!(ranged(value, bounds)?));
    }
    Ok(stored)
}

fn explicit_delegation(declared: &Value, options: &Value) -> Result<Map<String, Value>> {
    let declared = declared.as_object().filter(|declared| !declared.is_empty());
    let options = options.as_object();
    let (Some(declared), Some(options)) = (declared, options) else {
        return Err(invalid());
    };
    let mut stored = Map::new();
    for (name, value) in declared {
        let bounds = options.get(name).ok_or_else(invalid)?;
        if name == "targets" {
            stored.insert(name.clone(), json!(unique_strings(value, bounds)?));
        } else {
            stored.insert(name.clone(), json!(ranged(value, bounds)?));
        }
    }
    Ok(stored)
}
