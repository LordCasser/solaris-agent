//! `WatchStream` subscription and external inbox ingestion (`PostToInboxOptions`, `Session::post_to_inbox`)
//! with coalescing and 3-state wake.

use std::collections::HashSet;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::observation::views::project_watch_snapshot;
use crate::observation::watch::{WatchOptions, WatchStream};
use crate::records::conversation::{conversation_change, inbox_change, turn_change};
use crate::records::interaction::load_interactions;
use crate::runtime::collaboration::inbox::build_or_coalesce_external_inbox_record;
use crate::runtime::execution::turn_driver::ConversationTurnDriver;
use crate::runtime::tools::evidence::is_valid_artifact_ref;
use crate::session::Session;
use crate::util::ids::new_ref;
use crate::util::time::now;

/// Options for host-side non-human asynchronous inbox delivery via `Session::post_to_inbox` / `ConversationHandle::post_to_inbox`.
#[derive(Clone, Debug)]
pub struct PostToInboxOptions {
    pub conversation_id: Option<String>,
    pub source: String,
    pub content: String,
    pub data: Option<Value>,
    pub artifact_refs: Option<Vec<String>>,
    pub coalesce_key: Option<String>,
    pub request_id: Option<String>,
    /// `"always"` (default) | `"if_active"` | `"never"`
    pub wake: Option<String>,
}

impl PostToInboxOptions {
    pub fn new(source: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            conversation_id: None,
            source: source.into(),
            content: content.into(),
            data: None,
            artifact_refs: None,
            coalesce_key: None,
            request_id: None,
            wake: None,
        }
    }
}


impl Session {
    pub fn watch(&self, conversation_id: Option<&str>) -> Result<WatchStream> {
        self.watch_with(WatchOptions {
            conversation_id: conversation_id.map(str::to_owned),
            ..Default::default()
        })
    }

    pub fn watch_with(&self, options: WatchOptions) -> Result<WatchStream> {
        if self.core.is_closed_or_closing() {
            return Err(Error::new("session-closed", 503));
        }
        let resolved = self.watch_hub.resolve_options(&options)?;
        self.with_state(|st| {
            if let Some(ref cid) = resolved.conversation_id
                && st.get_conversation(cid).is_none()
            {
                return Err(Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid})));
            }
            let initial_snapshot = if resolved.allows_snapshot() {
                let surface_snap = self.surface_snapshot();
                Some(project_watch_snapshot(
                    st.journal.working_set(),
                    self.session_id(),
                    st.journal.seq(),
                    resolved.conversation_id.as_deref(),
                    Some(&surface_snap.profiles),
                    |cid| self.driver_phase(cid),
                ))
            } else {
                None
            };
            Ok(self.watch_hub.subscribe(resolved, initial_snapshot))
        })
    }


    pub async fn post_to_inbox(self: &Arc<Self>, opts: PostToInboxOptions) -> Result<Value> {
        let source = opts.source.trim().to_owned();
        if source.is_empty() || source.len() > 128 {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "source"})));
        }
        if opts.content.trim().is_empty() || opts.content.len() > 65_536 {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "content"})));
        }
        let wake = opts.wake.as_deref().unwrap_or("always");
        if !matches!(wake, "always" | "if_active" | "never") {
            return Err(
                Error::new("invalid-input", 400).with_details(json!({"field": "wake", "wake": wake}))
            );
        }
        if let Some(ref ck) = opts.coalesce_key
            && (ck.trim().is_empty() || ck.len() > 128)
        {
            return Err(
                Error::new("invalid-input", 400).with_details(json!({"field": "coalesceKey"}))
            );
        }
        if let Some(ref rid) = opts.request_id
            && rid.trim().is_empty()
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "requestId"})));
        }
        if let Some(ref d) = opts.data
            && (!d.is_object() || d.to_string().len() > 65_536)
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "data"})));
        }

        // Validate `artifactRefs` format (`p1.<sha256>` or `<sha256>`, rejecting bare UUIDs) and deduplicate.
        let clean_artifact_refs: Option<Vec<String>> = if let Some(ref raw_refs) = opts.artifact_refs {
            let mut seen = HashSet::new();
            let mut dedup = Vec::with_capacity(raw_refs.len());
            for r in raw_refs {
                let trimmed = r.trim();
                if !is_valid_artifact_ref(trimmed) {
                    return Err(Error::new("invalid-input", 400)
                        .with_details(json!({"field": "artifactRefs", "artifactRef": r})));
                }
                if seen.insert(trimmed.to_owned()) {
                    dedup.push(trimmed.to_owned());
                }
            }
            Some(dedup)
        } else {
            None
        };

        self.ensure_compatible()?;

        let cid = self.with_state(|st| {
            Ok(opts
                .conversation_id
                .clone()
                .unwrap_or_else(|| Self::foreground_id_locked(st)))
        })?;

        let clean_coalesce_key = opts.coalesce_key.as_ref().map(|s| s.trim().to_owned());
        let clean_request_id = opts.request_id.as_ref().map(|s| s.trim().to_owned());

        let fp_doc = {
            let d = json!({
                "source": source,
                "content": opts.content,
                "data": opts.data,
                "artifactRefs": clean_artifact_refs,
                "coalesceKey": clean_coalesce_key,
                "wake": wake,
            });
            use sha2::{Digest, Sha256};
            format!("{:x}", Sha256::digest(&crate::util::canonical_json_bytes(&d)))
        };

        let mut launch_turn: Option<(String, String)> = None;
        let mut notify_active_drv = false;

        let out = loop {
            let mut wait_drv: Option<Arc<ConversationTurnDriver>> = None;
            let step = self.with_state(|st| -> Result<Option<Value>> {
                let conv = st.get_conversation(&cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": cid}))
                })?;

                if let Some(ref rid) = clean_request_id {
                    let req_key = format!("conv:{cid}:event-req:{rid}");
                    if let Some(existing) = st
                        .journal
                        .get_record(&req_key)?
                        .filter(|v| v.is_object())
                    {
                        if existing["fingerprint"].as_str() != Some(fp_doc.as_str()) {
                            return Err(Error::new("request-id-conflict", 409)
                                .with_details(json!({"requestId": rid, "conversationId": cid})));
                        }
                        if let Some(stored) = existing.get("receipt").filter(|v| v.is_object()) {
                            let mut rep = stored.clone();
                            rep["replayed"] = json!(true);
                            return Ok(Some(rep));
                        }
                    }
                }

                if st.is_conv_record_closed_or_closing(&cid, &conv) {
                    return Err(Error::new("target-closed", 409)
                        .with_details(json!({"conversationId": cid})));
                }

                // Zero-pread verification that every `artifactRef` exists & is reachable on this
                // session's active branch via `SecondaryMetaIndex` (`CallMeta` + `MessageMeta`).
                let mut artifact_origins: std::collections::BTreeMap<String, String> =
                    std::collections::BTreeMap::new();
                if let Some(ref refs) = clean_artifact_refs {
                    for r in refs {
                        let is_p1 = r.starts_with("p1.");
                        let matches = st.journal.find_matching_artifact_producers(r);
                        let (found, origin_call_ref) = if let Some((meta, _)) = matches.first() {
                            let cr = (!meta.call_ref.is_empty()).then(|| meta.call_ref.clone());
                            (true, cr)
                        } else if !is_p1 && st.journal.has_committed_message_image_ref(r) {
                            (true, None)
                        } else {
                            (false, None)
                        };
                        if !found {
                            return Err(Error::new("artifact-not-found", 404)
                                .with_details(json!({"artifactRef": r})));
                        }
                        if let Some(orig_cr) = origin_call_ref {
                            artifact_origins.insert(r.clone(), orig_cr);
                        }
                    }
                }
                let origin_source_call_ref: Option<String> = clean_artifact_refs
                    .as_ref()
                    .and_then(|refs| refs.iter().find_map(|r| artifact_origins.get(r)))
                    .cloned();

                let lc = conv["lifecycle"].as_str().unwrap_or("idle");
                let drv_running = self.is_driver_running(&cid);
                if wake == "always" && lc == "idle" && drv_running {
                    wait_drv = self.drivers.lock().unwrap().get(&cid).cloned();
                    return Ok(None);
                }

                let (inbox_rec, coalesced, coalesce_count, effective_wake) =
                    build_or_coalesce_external_inbox_record(
                        st.journal.working_set(),
                        &cid,
                        &source,
                        &opts.content,
                        opts.data.as_ref(),
                        clean_artifact_refs.as_deref(),
                        origin_source_call_ref.as_deref(),
                        if artifact_origins.is_empty() {
                            None
                        } else {
                            Some(&artifact_origins)
                        },
                        clean_coalesce_key.as_deref(),
                        wake,
                    );
                let msg_id = inbox_rec["messageId"].as_str().unwrap_or_default().to_owned();
                let mut changes = vec![inbox_change(&cid, inbox_rec)];
                let stamp = now();
                let mut woke = false;
                let mut started_tid: Option<String> = None;

                // Strictly respect `Paused` and pending `ask_user`!
                let has_pending_ask =
                    load_interactions(st.journal.working_set(), Some(&cid), Some("pending"))
                        .iter()
                        .any(|i| i["kind"].as_str() == Some("ask_user"));

                let delivery = if lc == "paused" {
                    "queued_paused"
                } else if lc == "idle" && !drv_running {
                    if !has_pending_ask && effective_wake == "always" {
                        let tid = new_ref();
                        let rid = clean_request_id
                            .clone()
                            .unwrap_or_else(|| format!("event_{}", &new_ref()[..12]));
                        let mut upd = conv;
                        upd["lifecycle"] = json!("active");
                        upd["activeTurnId"] = json!(tid);
                        upd["updatedAt"] = json!(stamp);
                        changes.push(turn_change(json!({
                            "turnId": tid,
                            "conversationId": cid,
                            "requestId": rid,
                            "status": "running",
                            "createdAt": stamp,
                        })));
                        changes.push(conversation_change(upd));
                        launch_turn = Some((tid.clone(), rid));
                        started_tid = Some(tid);
                        woke = true;
                        "woke_idle_turn"
                    } else {
                        "queued_idle"
                    }
                } else {
                    if !has_pending_ask && effective_wake != "never" {
                        notify_active_drv = true;
                        woke = true;
                    }
                    "queued_active_turn"
                };

                let next_seq = st.journal.seq() + 1;
                let mut res = json!({
                    "conversationId": cid,
                    "messageId": msg_id,
                    "status": if woke { "woken" } else { "queued" },
                    "delivery": delivery,
                    "woke": woke,
                    "coalesced": coalesced,
                    "coalesceCount": coalesce_count,
                    "commitSeq": next_seq,
                    "replayed": false,
                });
                if let Some(ref rid) = clean_request_id {
                    res["requestId"] = json!(rid);
                }
                if let Some(ref tid) = started_tid {
                    res["turnId"] = json!(tid);
                }

                if let Some(ref rid) = clean_request_id {
                    changes.push(json!({
                        "id": format!("conv:{cid}:event-req:{rid}"),
                        "value": {
                            "requestId": rid,
                            "conversationId": cid,
                            "fingerprint": fp_doc,
                            "receipt": res.clone(),
                            "createdAt": stamp,
                        },
                    }));
                }

                let seq = st.commit_changes(&changes)?;
                res["commitSeq"] = json!(seq);
                Ok(Some(res))
            })?;

            if let Some(drv) = wait_drv {
                drv.wait_until_stopped().await;
                continue;
            }
            if let Some(v) = step {
                break v;
            }
        };

        let should_notify = launch_turn.is_some() || notify_active_drv;
        if !self.is_closing() {
            if let Some((tid, rid)) = launch_turn {
                self.driver_for(&cid).start_turn(tid, rid, true, None);
            } else if notify_active_drv {
                self.driver_for(&cid).notify_boundary();
            }
        }
        // P0-5: NEVER fire `notify_state_change` on `wake: "never"` (or `Paused`/`ask_user`),
        // otherwise `conversation_observe(wait=true)` would spuriously wake up!
        if should_notify {
            self.notify_state_change();
        }
        Ok(out)
    }

}
