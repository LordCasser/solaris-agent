//! Interactive/workflow session summary derived from the committed current branch.

use serde_json::{Value, json};

use super::SessionKind;
use super::state::{FINISHED, INPUT_PREFIX, OPEN_TURNS, SessionState};
use crate::errors::Result;
use crate::records::timeline::checked_timeline;

/// Derive the branch summary for the kinds that expose a timeline.
///
/// Input order comes from physical Journal insertion order. The timeline current and
/// all matching input/turn records are read under the caller's state lock; this does
/// not inspect local driving-task state or mutate the journal/projection.
pub(crate) fn view(state: &SessionState) -> Result<Option<Value>> {
    if !matches!(state.kind, SessionKind::Interactive | SessionKind::Workflow) {
        return Ok(None);
    }

    let timeline = checked_timeline(state.journal.records())?;
    let Some(current) = timeline.current else {
        return Ok(Some(json!({
            "branch": null,
            "status": "open",
            "active": false,
        })));
    };
    let branch = json!({"branchId": current.branch_id, "head": current.head});
    let inputs = state
        .journal
        .order()
        .iter()
        .filter_map(|id| {
            let request_id = id.strip_prefix(INPUT_PREFIX)?;
            let record = state.inputs.get(request_id)?;
            (record["branchId"].as_str() == Some(current.branch_id.as_str())).then_some(record)
        })
        .collect::<Vec<_>>();

    let (status, active) = match state.kind {
        SessionKind::Interactive => interactive_status(state, &inputs),
        SessionKind::Workflow => workflow_status(&inputs),
        SessionKind::Generation | SessionKind::Loop => unreachable!(),
    };
    Ok(Some(json!({
        "branch": branch,
        "status": status.unwrap_or("open"),
        "active": active,
    })))
}

fn interactive_status<'a>(
    state: &'a SessionState,
    inputs: &[&'a Value],
) -> (Option<&'a str>, bool) {
    let mut latest_turn = None;
    let mut active = false;
    let mut queued = false;

    for input in inputs {
        let input_status = input["status"].as_str().unwrap_or_default();
        queued |= input_status == "queued";
        let turn = input["turnId"]
            .as_str()
            .and_then(|turn_id| state.turns.get(turn_id));
        let Some(turn) = turn else {
            active |= input_status == "accepted" || input_status == "queued";
            continue;
        };

        let status = turn["status"].as_str().unwrap_or_default();
        if OPEN_TURNS.contains(&status) {
            return (Some(status), true);
        }
        latest_turn = Some(status);
    }

    if queued {
        (Some("queued"), true)
    } else {
        (latest_turn, active)
    }
}

fn workflow_status<'a>(inputs: &[&'a Value]) -> (Option<&'a str>, bool) {
    let current = inputs
        .iter()
        .find(|record| !FINISHED.contains(&record["status"].as_str().unwrap_or_default()))
        .or_else(|| {
            inputs
                .iter()
                .rev()
                .find(|record| record["status"] != "discarded")
        })
        .or_else(|| inputs.last());
    let active = inputs
        .iter()
        .any(|record| matches!(record["status"].as_str(), Some("accepted" | "blocked")));
    (current.and_then(|record| record["status"].as_str()), active)
}
