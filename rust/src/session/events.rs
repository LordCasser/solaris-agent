//! `WatchStream` subscription and external event ingestion (`PostEventOptions`, `Session::post_event`)
//! with coalescing and 3-state wake.

use std::collections::HashSet;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::observation::views::project_watch_snapshot;
use crate::observation::watch::WatchStream;
use crate::records::conversation::{conversation_change, inbox_change, turn_change};
use crate::records::interaction::load_interactions;
use crate::runtime::collaboration::inbox::build_or_coalesce_external_inbox_record;
use crate::runtime::execution::turn_driver::ConversationTurnDriver;
use crate::runtime::tools::evidence::{is_closed_artifact_producer, is_valid_artifact_ref};
use crate::session::Session;
use crate::util::ids::new_ref;
use crate::util::time::now;

/// Options for host-side non-human asynchronous event delivery via `Session::post_event` / `ConversationHandle::post_event`.
#[derive(Clone, Debug)]
pub struct PostEventOptions {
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

impl PostEventOptions {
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
        self.with_state(|st| {
            if let Some(cid) = conversation_id
                && st.get_conversation(cid).is_none()
            {
                return Err(Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid})));
            }
            let snap = project_watch_snapshot(
                st.journal.records(),
                self.session_id(),
                st.journal.seq(),
                conversation_id,
                |cid| self.driver_phase(cid),
            );
            Ok(self
                .watch_hub
                .subscribe(conversation_id.map(str::to_owned), snap))
        })
    }


    pub async fn post_event(self: &Arc<Self>, opts: PostEventOptions) -> Result<Value> {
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
            let mut d = json!({
                "source": source,
                "content": opts.content,
                "data": opts.data,
                "artifactRefs": clean_artifact_refs,
                "coalesceKey": clean_coalesce_key,
                "wake": wake,
            });
            d.sort_all_objects();
            use sha2::{Digest, Sha256};
            format!("{:x}", Sha256::digest(d.to_string().as_bytes()))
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
                        .records()
                        .get(&req_key)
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

                if conv["lifecycle"].as_str() == Some("closed") {
                    return Err(Error::new("target-closed", 409)
                        .with_details(json!({"conversationId": cid})));
                }

                // Verify every `artifactRef` exists & is reachable on this session's active branch,
                // and capture original producer `callRef`s (`sourceCallRef` + `artifactOrigins`).
                let mut artifact_origins: std::collections::BTreeMap<String, String> =
                    std::collections::BTreeMap::new();
                if let Some(ref refs) = clean_artifact_refs {
                    let recs = st.journal.records();
                    for r in refs {
                        let is_p1 = r.starts_with("p1.");
                        let mut found = false;
                        let mut origin_call_ref: Option<String> = None;
                        // Prefer continuation matches first (exact display bytes), then evidence.artifactRef.
                        for (k, v) in recs {
                            if k.starts_with("call:") && v.is_object() && is_closed_artifact_producer(v) {
                                let matched = if is_p1 {
                                    v["continuation"]["p1"].as_str() == Some(r.as_str())
                                } else {
                                    v["continuation"]["digest"].as_str() == Some(r.as_str())
                                };
                                if matched {
                                    found = true;
                                    origin_call_ref = v["callRef"]
                                        .as_str()
                                        .filter(|s| !s.is_empty())
                                        .map(str::to_owned);
                                    break;
                                }
                            }
                        }
                        if !found && !is_p1 {
                            for (k, v) in recs {
                                if k.starts_with("call:")
                                    && v.is_object()
                                    && is_closed_artifact_producer(v)
                                    && v["evidence"]["artifactRef"].as_str() == Some(r.as_str())
                                {
                                    found = true;
                                    origin_call_ref = v["callRef"]
                                        .as_str()
                                        .filter(|s| !s.is_empty())
                                        .map(str::to_owned);
                                    break;
                                }
                            }
                        }
                        if !found && !is_p1 {
                            for (k, v) in recs {
                                if k.contains(":msg:")
                                    && v.is_object()
                                    && let Some(parts) = v["parts"].as_array()
                                    && parts.iter().any(|p| {
                                        p["artifactRef"].as_str() == Some(r.as_str())
                                            || p["sha256"].as_str() == Some(r.as_str())
                                    })
                                {
                                    found = true;
                                    break;
                                }
                            }
                        }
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
                        st.journal.records(),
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
                    load_interactions(st.journal.records(), Some(&cid), Some("pending"))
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
