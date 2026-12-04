//! Two-phase explicit `recover()` convergence: settles offline-expired HITL interactions,
//! repairs orphaned running CallRecords/TurnRecords/Attempts, pairs missing tool receipts,
//! re-arms unexpired HITL timers, settles all 4 delegation classes, and resumes recoverable turns.

mod hitl;
mod interactions;
mod phase1;
mod phase2;

use std::sync::Arc;

use serde_json::Value;

use crate::errors::Result;
use crate::runtime::host::SessionCore;
use crate::util::time::now;

use super::turn_driver::{ExecutionHost, RecoveredPendingCall};

pub(crate) use hitl::prepare_paused_hitl_before_resume_locked;

/// Explicit deterministic recovery after cold open / SIGKILL (P0-C, P0-11, P0-12, P1-10).
pub(crate) async fn recover_session(host: &Arc<dyn ExecutionHost>) -> Result<Value> {
    let core = host.core();
    let mut expired_hitl_recs: Vec<Value> = Vec::new();
    let mut resume_launches: Vec<(String, String, String, Option<Vec<RecoveredPendingCall>>)> =
        Vec::new();
    let mut idle_to_drain: Vec<String> = Vec::new();

    let live_running_cids = host.live_running_cids();

    let (res, compatible) = core.with_state(|st| -> Result<(Value, bool)> {
        let stamp = now();
        let mut changes: Vec<Value> = Vec::new();
        let records_snap = st.journal.working_set().clone();
        let compatible = core.implementation_info_locked(st)["compatible"]
            .as_bool()
            .unwrap_or(false);
        let root_cid = SessionCore::root_conversation_id_locked(st);

        let phase1_state = phase1::run_recovery_phase1_locked(
            core,
            st,
            &records_snap,
            &live_running_cids,
            &root_cid,
            &stamp,
            &mut changes,
            &mut expired_hitl_recs,
        )?;
        let res = phase2::run_recovery_phase2_locked(
            host,
            st,
            &records_snap,
            &live_running_cids,
            &root_cid,
            compatible,
            &stamp,
            phase1_state,
            changes,
            &expired_hitl_recs,
            &mut resume_launches,
            &mut idle_to_drain,
        )?;
        Ok((res, compatible))
    })?;

    if !expired_hitl_recs.is_empty() {
        host.interactions()
            .finalize_settled_records(&expired_hitl_recs);
    }
    for (cid, tid, rid, pending_calls) in resume_launches {
        host.driver_for(&cid)
            .start_turn(tid, rid, false, pending_calls);
    }
    if compatible {
        for cid in idle_to_drain {
            host.drain_one_follow_up(cid).await;
        }
    }
    core.notify_state_change();
    Ok(res)
}
