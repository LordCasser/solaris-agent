//! loop 调度记录:日志键、形状与固定时点算术。
//!
//! 一条 loop 记录是一个 session 的持久调度:首次接纳的锚点、间隔、仍持有调度
//! 的轮次 requestId,以及下一个固定时点。每轮收尾时它与该轮的 input 终态在同一
//! 批里以同一日志 id 重新追加,因此重放永远不会出现"轮已收尾而调度仍是旧的"。
//! 算术只由"锚点加整数倍间隔"构成:`next_after` 严格晚于给定时点,被跨过的时点
//! 永不返回,`later` 让 `nextAt` 只前进。

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::util::{clone, epoch_ms, iso_at};

/// 调度记录在日志里的变更 id:一个 session 只有一条。
pub(crate) const LOOP_KEY: &str = "loop";
/// 服务生成的每一轮 requestId 的保留前缀。
pub(crate) const REQUEST_PREFIX: &str = "loop-";

/// 锚点加 `index` 个完整间隔得到的固定时点。
pub(crate) fn point(anchor_at: &str, interval_ms: i64, index: i64) -> String {
    iso_at(epoch_ms(anchor_at).unwrap_or_default() + index * interval_ms)
}

/// 锚点到某一刻之间容纳了多少个完整间隔;早于锚点按 0 计。
fn whole_intervals(anchor_at: &str, interval_ms: i64, instant: &str) -> i64 {
    let delta = epoch_ms(instant).unwrap_or_default() - epoch_ms(anchor_at).unwrap_or_default();
    (delta / interval_ms).max(0)
}

/// 某一刻之前(含该刻)最近的一个固定时点:迟到的唤醒只取这一个。
pub(crate) fn passed_point(anchor_at: &str, interval_ms: i64, instant: &str) -> String {
    point(
        anchor_at,
        interval_ms,
        whole_intervals(anchor_at, interval_ms, instant),
    )
}

/// 某一刻之后第一个固定时点;被跨过的时点不会返回。
pub(crate) fn next_after(anchor_at: &str, interval_ms: i64, instant: &str) -> String {
    point(
        anchor_at,
        interval_ms,
        whole_intervals(anchor_at, interval_ms, instant) + 1,
    )
}

/// `nextAt` 只前进:取已保存时点与算出时点中较晚的一个。
pub(crate) fn later(stored: &str, candidate: &str) -> String {
    if epoch_ms(candidate).unwrap_or_default() >= epoch_ms(stored).unwrap_or_default() {
        candidate.to_owned()
    } else {
        stored.to_owned()
    }
}

/// 一个固定时点的稳定 requestId:同一时点因此只会被接纳一次。
pub(crate) fn request_id(instant: &str) -> String {
    format!("{REQUEST_PREFIX}{}", epoch_ms(instant).unwrap_or_default())
}

/// 首个外部轮的调度:它已接纳且正在运行。
pub(crate) fn first_record(anchor_at: &str, interval_ms: i64, request_id: &str) -> Value {
    json!({
        "anchorAt": anchor_at,
        "intervalMs": interval_ms,
        "nextAt": point(anchor_at, interval_ms, 1),
        "active": request_id,
        "rounds": 1,
        "first": request_id,
    })
}

/// 登记为某一时点接纳的轮;`nextAt` 只前进。
pub(crate) fn admitted(record: &Value, request_id: &str, instant: &str) -> Value {
    let following = next_after(anchor(record), interval(record), instant);
    revised(
        record,
        &[
            ("active", json!(request_id)),
            ("rounds", json!(count(record) + 1)),
            ("nextAt", json!(later(next_at(record), &following))),
        ],
    )
}

/// 清除活动轮,并把下一时点推进到它收尾时刻之后。
///
/// 轮级 `blocked` 随该轮结束:它只描述活动轮的检查点,轮已收尾就不能继续挡住
/// 下一时点。调度级受阻没有活动轮,不会走到这里。
pub(crate) fn settled(record: &Value, instant: &str) -> Value {
    let mut cleared = revised(record, &[("active", Value::Null)]);
    cleared
        .as_object_mut()
        .expect("a loop record is an object")
        .remove("blocked");
    if stopped_at(record).is_some() {
        return cleared;
    }
    let following = next_after(anchor(record), interval(record), instant);
    revised(
        &cleared,
        &[("nextAt", json!(later(next_at(record), &following)))],
    )
}

/// 结束调度:正在运行的轮已收尾,未来时点不再触发。
pub(crate) fn stopped(record: &Value, instant: &str) -> Value {
    revised(&settled(record, instant), &[("stoppedAt", json!(instant))])
}

/// 首次接纳前的会话停止:没有锚点,也没有输入。
pub(crate) fn stopped_unadmitted(instant: &str) -> Value {
    json!({"stoppedAt": instant, "rounds": 0})
}

/// 调度是否已经记下停止。缺失或 JSON null 都还没停。
pub(crate) fn is_stopped(record: Option<&Value>) -> bool {
    record.is_some_and(|record| stopped_at(record).is_some())
}

/// 调度保持受阻直到宿主决定:没有定时器,也不自行重试。
pub(crate) fn blocked(record: &Value, code: &str) -> Value {
    revised(record, &[("blocked", json!(code))])
}

/// 一条调度状态是否不装定时器:正在运行、已停止或已受阻。
pub(crate) fn holds_no_wait(record: &Value) -> bool {
    stopped_at(record).is_some() || blocked_code(record).is_some() || record["active"].is_string()
}

/// 调度状态:stopped、blocked、running,或在等下一个时点。
pub(crate) fn schedule_status(record: &Value) -> &'static str {
    if stopped_at(record).is_some() {
        return "stopped";
    }
    if blocked_code(record).is_some() {
        return "blocked";
    }
    if record["active"].is_string() {
        "running"
    } else {
        "waiting"
    }
}

/// 校验一条重放出的调度记录;任何偏离都是会话损坏。
///
/// 首次接纳前保存的停止只有 `{stoppedAt, rounds:0}`。这条记录上出现锚点或
/// 输入身份就是损坏;已经接纳过的调度,`rounds` 至少为 1。
pub(crate) fn checked(record: &Value) -> Result<Value> {
    let Some(object) = record.as_object() else {
        return Err(corrupt());
    };
    if object.get("rounds").and_then(Value::as_i64) == Some(0) {
        return checked_unadmitted(record);
    }
    for field in ["anchorAt", "nextAt", "first"] {
        if !object.get(field).is_some_and(Value::is_string) {
            return Err(corrupt());
        }
    }
    for field in ["intervalMs", "rounds"] {
        if object
            .get(field)
            .and_then(Value::as_i64)
            .is_none_or(|value| value < 1)
        {
            return Err(corrupt());
        }
    }
    for field in ["active", "stoppedAt", "blocked"] {
        match object.get(field) {
            None | Some(Value::Null) | Some(Value::String(_)) => {}
            _ => return Err(corrupt()),
        }
    }
    Ok(clone(record))
}

/// 只接受未接纳停止;这里再出现锚点,就等于已经有一轮。
fn checked_unadmitted(record: &Value) -> Result<Value> {
    let object = record.as_object().ok_or_else(corrupt)?;
    if object.len() != 2 || !object.contains_key("stoppedAt") || !object.contains_key("rounds") {
        return Err(corrupt());
    }
    if object.get("rounds").and_then(Value::as_i64) != Some(0) {
        return Err(corrupt());
    }
    match object.get("stoppedAt").and_then(Value::as_str) {
        Some(instant) if !instant.is_empty() => Ok(clone(record)),
        _ => Err(corrupt()),
    }
}

fn anchor(record: &Value) -> &str {
    record["anchorAt"].as_str().unwrap_or_default()
}

fn next_at(record: &Value) -> &str {
    record["nextAt"].as_str().unwrap_or_default()
}

fn interval(record: &Value) -> i64 {
    record["intervalMs"].as_i64().unwrap_or_default()
}

fn count(record: &Value) -> i64 {
    record["rounds"].as_i64().unwrap_or_default()
}

fn stopped_at(record: &Value) -> Option<&str> {
    record.get("stoppedAt").and_then(|value| value.as_str())
}

fn blocked_code(record: &Value) -> Option<&str> {
    record.get("blocked").and_then(|value| value.as_str())
}

/// 换掉给定字段,其余事实原样保留。
fn revised(record: &Value, fields: &[(&str, Value)]) -> Value {
    let mut revised = clone(record);
    let object = revised.as_object_mut().expect("a loop record is an object");
    for (field, value) in fields {
        object.insert((*field).to_owned(), value.clone());
    }
    revised
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        LOOP_KEY, admitted, blocked, checked, first_record, holds_no_wait, is_stopped, later,
        next_after, passed_point, point, request_id, schedule_status, settled, stopped,
        stopped_unadmitted,
    };

    const HOUR: i64 = 3_600_000;
    const TEN: &str = "2026-01-01T10:00:00.000Z";

    fn schedule() -> serde_json::Value {
        first_record(TEN, HOUR, "r1")
    }

    #[test]
    fn points_are_whole_intervals_from_the_anchor() {
        assert_eq!(point(TEN, HOUR, 0), TEN);
        assert_eq!(point(TEN, HOUR, 2), "2026-01-01T12:00:00.000Z");
        assert_eq!(
            next_after(TEN, HOUR, "2026-01-01T11:20:00.000Z"),
            "2026-01-01T12:00:00.000Z"
        );
        assert_eq!(next_after(TEN, HOUR, TEN), "2026-01-01T11:00:00.000Z");
        assert_eq!(
            passed_point(TEN, HOUR, "2026-01-01T12:30:00.000Z"),
            "2026-01-01T12:00:00.000Z"
        );
        // 时钟向后调整:不退回锚点之前。
        assert_eq!(passed_point(TEN, HOUR, "2026-01-01T09:00:00.000Z"), TEN);
    }

    #[test]
    fn next_at_only_moves_forward() {
        assert_eq!(
            later("2026-01-01T12:00:00.000Z", "2026-01-01T11:00:00.000Z"),
            "2026-01-01T12:00:00.000Z"
        );
        assert_eq!(
            later("2026-01-01T12:00:00.000Z", "2026-01-01T13:00:00.000Z"),
            "2026-01-01T13:00:00.000Z"
        );
        assert_eq!(
            later("2026-01-01T12:00:00.000Z", "2026-01-01T12:00:00.000Z"),
            "2026-01-01T12:00:00.000Z"
        );
    }

    #[test]
    fn a_round_identity_is_the_epoch_milliseconds_of_its_point() {
        assert_eq!(
            request_id("2026-01-01T12:00:00.000Z"),
            format!("loop-{}", 1_767_268_800_000i64)
        );
    }

    #[test]
    fn admission_and_settlement_keep_the_schedule_facts() {
        let first = schedule();
        assert_eq!(
            first,
            json!({"anchorAt": TEN, "intervalMs": HOUR, "nextAt": "2026-01-01T11:00:00.000Z",
                    "active": "r1", "rounds": 1, "first": "r1"})
        );
        let second = admitted(&first, "loop-2", "2026-01-01T11:00:00.000Z");
        assert_eq!(
            (second["active"].as_str(), second["rounds"].as_i64()),
            (Some("loop-2"), Some(2))
        );
        assert_eq!(second["nextAt"], "2026-01-01T12:00:00.000Z");
        assert_eq!(second["first"], "r1", "固定的那个外部输入不随轮次改变");
        // 11:20 收尾:下一个时点是 12:00,不是 11:30,也不在 11:20 补跑。
        let cleared = settled(&second, "2026-01-01T11:20:00.000Z");
        assert!(cleared["active"].is_null());
        assert_eq!(cleared["nextAt"], "2026-01-01T12:00:00.000Z");
        assert_eq!(holds_no_wait(&cleared), false);
        assert_eq!(holds_no_wait(&second), true);
    }

    #[test]
    fn stopping_and_blocking_end_the_wait() {
        let running = schedule();
        let ended = stopped(&running, "2026-01-01T10:30:00.000Z");
        assert!(ended["active"].is_null());
        assert_eq!(ended["stoppedAt"], "2026-01-01T10:30:00.000Z");
        assert_eq!(schedule_status(&ended), "stopped");
        assert!(holds_no_wait(&ended));
        // 已停止的调度不再推进下一时点。
        assert_eq!(
            settled(&ended, "2026-01-01T12:00:00.000Z")["nextAt"],
            ended["nextAt"]
        );
        let blocked_record = blocked(&running, "invalid-input");
        assert_eq!(
            (
                schedule_status(&blocked_record),
                blocked_record["blocked"].as_str()
            ),
            ("blocked", Some("invalid-input"))
        );
        assert!(holds_no_wait(&blocked_record));
        // 轮级受阻随该轮收尾清除,下一时点才能装上;调度级受阻没有活动轮,不经这里。
        let resumed = settled(&blocked_record, "2026-01-01T11:00:00.000Z");
        assert!(resumed.get("blocked").is_none());
        assert_eq!(schedule_status(&resumed), "waiting");
        assert_eq!(
            schedule_status(&settled(&running, "2026-01-01T11:00:00.000Z")),
            "waiting"
        );
    }

    #[test]
    fn replayed_schedules_are_validated_before_use() {
        assert_eq!(checked(&schedule()).unwrap()["anchorAt"], TEN);
        assert_eq!(checked(&json!(null)).unwrap_err().code, "corrupt-session");
        assert_eq!(
            checked(&json!({"intervalMs": HOUR, "rounds": 1}))
                .unwrap_err()
                .code,
            "corrupt-session"
        );
        let zero_rounds =
            json!({"anchorAt": TEN, "nextAt": TEN, "first": "r1", "intervalMs": HOUR, "rounds": 0});
        assert_eq!(checked(&zero_rounds).unwrap_err().code, "corrupt-session");
        let bad_interval =
            json!({"anchorAt": TEN, "nextAt": TEN, "first": "r1", "intervalMs": 0, "rounds": 1});
        assert_eq!(checked(&bad_interval).unwrap_err().code, "corrupt-session");
        assert_eq!(checked(&json!({"anchorAt": TEN, "nextAt": TEN, "first": "r1", "intervalMs": HOUR, "rounds": 1, "active": 7})).unwrap_err().code, "corrupt-session");
        assert_eq!(checked(&json!({"anchorAt": TEN, "nextAt": TEN, "first": "r1", "intervalMs": HOUR, "rounds": 1, "blocked": true})).unwrap_err().code, "corrupt-session");
        assert!(checked(&json!({"anchorAt": TEN, "nextAt": TEN, "first": "r1", "intervalMs": HOUR, "rounds": 1, "active": ""})).is_ok());
        assert_eq!(checked(&json!({"anchorAt": TEN, "nextAt": TEN, "first": "r1", "intervalMs": HOUR, "rounds": 1, "active": null})).unwrap()["active"].is_null(), true);
        let unadmitted = stopped_unadmitted(TEN);
        assert_eq!(checked(&unadmitted).unwrap(), unadmitted);
        assert!(is_stopped(Some(&unadmitted)));
        assert!(!is_stopped(None));
        assert_eq!(schedule_status(&unadmitted), "stopped");
        assert!(holds_no_wait(&unadmitted));
        assert_eq!(
            checked(&json!({"stoppedAt": "", "rounds": 0}))
                .unwrap_err()
                .code,
            "corrupt-session"
        );
        assert_eq!(
            checked(&json!({"stoppedAt": TEN, "rounds": 0, "first": "r1"}))
                .unwrap_err()
                .code,
            "corrupt-session"
        );
        assert_eq!(LOOP_KEY, "loop");
    }
}
