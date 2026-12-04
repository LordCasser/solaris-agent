//! Indexed, branch-aware read projections (`messages_page`, `tool_facts_by_refs`,
//! `message_summaries`, `InspectorSessionView`, `SessionSummary`, `artifact_source`,
//! and `read_artifact`) built on `Journal`'s `SecondaryMetaIndex` and shallow on-demand `pread` (Layer 5).

mod artifacts;
mod messages;
#[cfg(test)]
mod tests;
mod tool_facts;
mod types;

use std::collections::BTreeSet;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::{
    SESSION_META_KEY, conversation_key, foreground_conversation_id_from_meta,
};
use crate::records::timeline::{checked_timeline, visible};
use crate::storage::Journal;

pub(crate) use artifacts::{project_artifact_source, project_read_artifact};
pub(crate) use messages::{
    project_branches, project_conversations_summary, project_inspector_session_view,
    project_last_response_from_journal, project_message_summaries, project_messages_page,
    project_turns_in_branch,
};
pub(crate) use tool_facts::{
    build_tool_schedule_view, extract_call_id, inspect_call_arguments_meta,
    project_tool_facts_by_refs, project_tool_facts_from_journal, project_tool_value_from_journal,
};
pub use types::{
    ArtifactKind, ArtifactSlice, ArtifactSource, ArtifactSourceKind, BranchSummary,
    DEFAULT_READ_ARTIFACT_BYTES, InspectorSessionView, MAX_READ_ARTIFACT_BYTES,
    MessageSummariesOptions, MessageSummary, MessageSummaryPage, MessagesPage, MessagesPageOptions,
    MessagesPageQuery, ReadArtifactOptions, SessionSummary, SessionSummaryStatus,
    ToolFactsByRefsOptions, ToolFactsByRefsResult, ToolFactsOptions,
};

pub(super) struct ResolvedBranch {
    pub branch_id: Option<String>,
    pub branch_seqs: Option<BTreeSet<u64>>,
}

pub(super) fn resolve_branch_view(
    journal: &Journal,
    branch_id: Option<&str>,
) -> Result<ResolvedBranch> {
    let tl = checked_timeline(journal.working_set())?;
    if tl.current.is_none() && branch_id.is_none() {
        return Ok(ResolvedBranch {
            branch_id: None,
            branch_seqs: None,
        });
    }
    let vis = visible(&tl, branch_id, None)?.ok_or_else(|| {
        Error::new("branch-not-found", 404).with_details(json!({"branchId": branch_id}))
    })?;
    let is_active = branch_id.is_none()
        || tl
            .current
            .as_ref()
            .is_some_and(|c| Some(c.branch_id.as_str()) == vis.branch_id.as_deref());
    Ok(ResolvedBranch {
        branch_id: vis.branch_id,
        branch_seqs: if is_active { None } else { vis.seqs },
    })
}

pub(super) fn resolve_conversation_in_branch(
    journal: &mut Journal,
    requested_cid: Option<&str>,
    branch_seqs: Option<&BTreeSet<u64>>,
) -> Result<String> {
    let cid = match requested_cid {
        Some(c) => c.to_owned(),
        None => {
            let meta = match branch_seqs {
                None => journal.working_set().get(SESSION_META_KEY).cloned(),
                Some(seqs) => journal.get_record_in_branch(SESSION_META_KEY, Some(seqs))?,
            };
            meta.as_ref()
                .map(foreground_conversation_id_from_meta)
                .unwrap_or("main")
                .to_owned()
        }
    };
    let exists = match branch_seqs {
        None => journal
            .working_set()
            .get(&conversation_key(&cid))
            .is_some_and(Value::is_object),
        Some(seqs) => journal
            .get_record_in_branch(&conversation_key(&cid), Some(seqs))?
            .is_some_and(|v| v.is_object()),
    };
    if !exists {
        return Err(Error::new("conversation-not-found", 404)
            .with_details(json!({"conversationId": cid})));
    }
    Ok(cid)
}
