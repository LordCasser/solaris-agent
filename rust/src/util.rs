//! 横切叶子工具:不需要知道 session、记录或当前授权的小函数。
//!
//! 每项进入这里之前先回答“为什么没有所有者”;需要决定授权、提交、重试
//! 或恢复资格的逻辑留在拥有该状态的模块。

pub mod base64;
pub(crate) mod ids;
pub(crate) mod json;
pub mod time;

#[allow(unused_imports)]
pub(crate) use ids::new_ref;

#[allow(unused_imports)]
pub(crate) use json::{canonical_json_bytes, canonical_json_string};

#[allow(unused_imports)]
pub(crate) use time::{
    Timer, call_later, deadline_after, epoch_ms, expired, iso_at, now, remaining,
};
