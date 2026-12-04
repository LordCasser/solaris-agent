//! Branch-scoped, zero-disk-I/O artifact provenance (`project_artifact_source`) and
//! symlink-safe, full-file SHA-256-verified read-only slicing (`project_read_artifact`).

use std::path::Path;

use serde_json::json;

use crate::errors::{Error, Result};
use crate::records::summary::CallMeta;
use crate::records::timeline::{checked_timeline, visible};
use crate::runtime::tools::evidence::{is_valid_artifact_ref, read_verified_artifact_file};
use crate::storage::Journal;

use super::types::{
    ArtifactKind, ArtifactSlice, ArtifactSource, ArtifactSourceKind, DEFAULT_READ_ARTIFACT_BYTES,
    MAX_READ_ARTIFACT_BYTES, MAX_SAFE_INTEGER, ReadArtifactOptions,
};

fn tool_artifact_source(
    artifact_ref: &str,
    sha256: String,
    content_kind: ArtifactKind,
    kind: ArtifactSourceKind,
    meta: &CallMeta,
) -> ArtifactSource {
    ArtifactSource {
        artifact_ref: artifact_ref.to_owned(),
        sha256,
        content_kind,
        kind,
        conversation_id: meta.conversation_id.clone(),
        turn_id: meta.turn_id.clone(),
        call_ref: Some(meta.call_ref.clone()),
        tool_name: Some(meta.name.clone()),
        request_ref: None,
        model: None,
        purpose: None,
        message_index: None,
        role: None,
    }
}

/// Deterministic zero-disk-I/O artifact ownership & provenance resolution over `SecondaryMetaIndex`.
///
/// Strict cross-language precedence & tie-breaking:
/// - Tier 0 (`p1.<64-hex>`): `CallMeta.p1` earliest `(firstCommitSeq ASC, changeIndex ASC)`
/// - Tier (a1) (`<64-hex>`): `CallMeta.evidence_artifact_ref` (`tool_evidence`, `Json`)
/// - Tier (a2) (`<64-hex>`): `CallMeta.args_artifact_ref` (`tool_arguments`, `Json`)
/// - Tier (a3) (`<64-hex>`): `CallMeta.prepared_artifact_ref` (`tool_prepared`, `Json`)
/// - Tier (b) (`<64-hex>`): `RequestMeta.result_body_artifact_ref` earliest `(commitSeq ASC, requestRef ASCII ASC)` (`response_body`, `Json`)
/// - Tier (c) (`<64-hex>`): `CallMeta.continuation_digest` (`tool_continuation`, `Text`)
/// - Tier (d1) (`<64-hex>`): `CallMeta.receipt_image_refs` (`tool_image`, `Binary`)
/// - Tier (d2) (`<64-hex>`): `MessageMeta.image_artifact_refs` earliest `(conversationId ASCII ASC, messageIndex ASC)` (`message_image`, `Binary`)
fn resolve_artifact_source_in_branch(
    journal: &Journal,
    artifact_ref: &str,
    branch_id: Option<&str>,
) -> Result<Option<(ArtifactSource, String)>> {
    if !is_valid_artifact_ref(artifact_ref) {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "artifactRef", "artifactRef": artifact_ref})));
    }

    let tl = checked_timeline(journal.working_set())?;
    let (target_branch_id, vis_seqs, is_active) =
        if tl.current.is_none() && branch_id.is_none() {
            (None, None, true)
        } else {
            let vis = visible(&tl, branch_id, None)?.ok_or_else(|| {
                Error::new("branch-not-found", 404).with_details(json!({"branchId": branch_id}))
            })?;
            let active = branch_id.is_none()
                || tl
                    .current
                    .as_ref()
                    .is_some_and(|c| Some(c.branch_id.as_str()) == vis.branch_id.as_deref());
            (vis.branch_id, vis.seqs, active)
        };

    let call_filter_seqs = if is_active { None } else { vis_seqs.as_ref() };
    // Already deterministically sorted by `(firstCommitSeq ASC, changeIndex ASC, key ASCII ASC)`.
    let branch_calls = journal.resolve_branch_calls_meta(call_filter_seqs);

    if artifact_ref.starts_with("p1.") {
        // Tier 0: `p1.<64-hex>` -> `CallMeta.p1`
        for (_, _, meta) in &branch_calls {
            if meta.p1.as_deref() == Some(artifact_ref)
                && let Some(ref digest) = meta.continuation_digest
            {
                let src = tool_artifact_source(
                    artifact_ref,
                    digest.clone(),
                    ArtifactKind::Text,
                    ArtifactSourceKind::ToolContinuation,
                    meta,
                );
                return Ok(Some((src, format!("{digest}.json"))));
            }
        }
        return Ok(None);
    }

    // Tier (a1): `CallMeta.evidence_artifact_ref` -> `tool_evidence` (Json)
    for (_, _, meta) in &branch_calls {
        if meta.evidence_artifact_ref.as_deref() == Some(artifact_ref) {
            let src = tool_artifact_source(
                artifact_ref,
                artifact_ref.to_owned(),
                ArtifactKind::Json,
                ArtifactSourceKind::ToolEvidence,
                meta,
            );
            return Ok(Some((src, format!("{artifact_ref}.json"))));
        }
    }

    // Tier (a2): `CallMeta.args_artifact_ref` -> `tool_arguments` (Json)
    for (_, _, meta) in &branch_calls {
        if meta.args_artifact_ref.as_deref() == Some(artifact_ref) {
            let src = tool_artifact_source(
                artifact_ref,
                artifact_ref.to_owned(),
                ArtifactKind::Json,
                ArtifactSourceKind::ToolArguments,
                meta,
            );
            return Ok(Some((src, format!("{artifact_ref}.json"))));
        }
    }

    // Tier (a3): `CallMeta.prepared_artifact_ref` -> `tool_prepared` (Json)
    for (_, _, meta) in &branch_calls {
        if meta.prepared_artifact_ref.as_deref() == Some(artifact_ref) {
            let src = tool_artifact_source(
                artifact_ref,
                artifact_ref.to_owned(),
                ArtifactKind::Json,
                ArtifactSourceKind::ToolPrepared,
                meta,
            );
            return Ok(Some((src, format!("{artifact_ref}.json"))));
        }
    }

    // Tier (b): Branch-visible `RequestMeta.result_body_artifact_ref` (sorted by `(commitSeq ASC, requestRef ASCII ASC)`)
    let branch_requests = journal.resolve_branch_requests_meta(
        &tl,
        target_branch_id.as_deref(),
        vis_seqs.as_ref(),
    );
    for (_, rm) in branch_requests {
        if rm.result_body_artifact_ref.as_deref() == Some(artifact_ref) {
            let src = ArtifactSource {
                artifact_ref: artifact_ref.to_owned(),
                sha256: artifact_ref.to_owned(),
                content_kind: ArtifactKind::Json,
                kind: ArtifactSourceKind::ResponseBody,
                conversation_id: rm.conversation_id.clone().unwrap_or_default(),
                turn_id: rm.turn_id.clone(),
                call_ref: None,
                tool_name: None,
                request_ref: Some(rm.request_ref.clone()),
                model: Some(rm.model.clone().unwrap_or_default()),
                purpose: Some(
                    rm.purpose
                        .clone()
                        .unwrap_or_else(|| "turn".to_owned()),
                ),
                message_index: None,
                role: None,
            };
            return Ok(Some((src, format!("{artifact_ref}.json"))));
        }
    }

    // Tier (c): `CallMeta.continuation_digest` -> `tool_continuation` (Text)
    for (_, _, meta) in &branch_calls {
        if meta.continuation_digest.as_deref() == Some(artifact_ref) {
            let src = tool_artifact_source(
                artifact_ref,
                artifact_ref.to_owned(),
                ArtifactKind::Text,
                ArtifactSourceKind::ToolContinuation,
                meta,
            );
            return Ok(Some((src, format!("{artifact_ref}.json"))));
        }
    }

    // Tier (d1): `CallMeta.receipt_image_refs` -> `tool_image` (Binary)
    for (_, _, meta) in &branch_calls {
        if meta.receipt_image_refs.iter().any(|r| r == artifact_ref) {
            let src = tool_artifact_source(
                artifact_ref,
                artifact_ref.to_owned(),
                ArtifactKind::Binary,
                ArtifactSourceKind::ToolImage,
                meta,
            );
            return Ok(Some((src, format!("{artifact_ref}.bin"))));
        }
    }

    // Tier (d2): `MessageMeta.image_artifact_refs` (sorted by `(conversationId ASCII ASC, messageIndex ASC)`) -> `message_image` (Binary)
    let branch_messages = journal.resolve_all_branch_messages_meta(call_filter_seqs);
    for mm in branch_messages {
        if mm.image_artifact_refs.iter().any(|r| r == artifact_ref) {
            let src = ArtifactSource {
                artifact_ref: artifact_ref.to_owned(),
                sha256: artifact_ref.to_owned(),
                content_kind: ArtifactKind::Binary,
                kind: ArtifactSourceKind::MessageImage,
                conversation_id: mm.cid.clone(),
                turn_id: mm.turn_id.clone(),
                call_ref: mm.call_ref.clone(),
                tool_name: mm.name.clone(),
                request_ref: None,
                model: None,
                purpose: None,
                message_index: Some(mm.index),
                role: Some(mm.role.clone()),
            };
            return Ok(Some((src, format!("{artifact_ref}.bin"))));
        }
    }

    Ok(None)
}

/// Zero-disk-I/O, zero-`pread` artifact provenance lookup scoped to the active or specified `branch_id`.
pub(crate) fn project_artifact_source(
    journal: &Journal,
    artifact_ref: &str,
    branch_id: Option<&str>,
) -> Result<Option<ArtifactSource>> {
    Ok(resolve_artifact_source_in_branch(journal, artifact_ref, branch_id)?.map(|(src, _)| src))
}

/// Branch-scoped, symlink-safe, full-file SHA-256-verified read-only artifact slicing.
///
/// Always checks symlink safety and verifies full-file SHA-256 BEFORE applying `offset`/`limit` slicing.
pub(crate) fn project_read_artifact(
    journal: &Journal,
    artifacts_dir: &Path,
    artifact_ref: &str,
    options: &ReadArtifactOptions,
) -> Result<ArtifactSlice> {
    if !is_valid_artifact_ref(artifact_ref) {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "artifactRef", "artifactRef": artifact_ref})));
    }
    if options.offset > MAX_SAFE_INTEGER {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "offset", "offset": options.offset})));
    }
    let limit = options.limit.unwrap_or(DEFAULT_READ_ARTIFACT_BYTES);
    if !(1..=MAX_READ_ARTIFACT_BYTES).contains(&limit) {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "field": "limit",
            "limit": limit,
            "maxBytes": MAX_READ_ARTIFACT_BYTES,
        })));
    }

    let Some((source, filename)) =
        resolve_artifact_source_in_branch(journal, artifact_ref, options.branch_id.as_deref())?
    else {
        return Err(Error::new("artifact-not-found", 404)
            .with_details(json!({"artifactRef": artifact_ref})));
    };

    // Always verify non-symlink regular file + full-file SHA-256 BEFORE slicing (even when
    // `offset >= total_bytes` or `total_bytes == 0`)!
    let raw = read_verified_artifact_file(artifacts_dir, &filename, &source.sha256, artifact_ref)?;

    let total_bytes = raw.len() as u64;
    let bytes = if options.offset >= total_bytes {
        Vec::new()
    } else {
        let start = options.offset as usize;
        let end = start.saturating_add(limit).min(raw.len());
        raw[start..end].to_vec()
    };
    let done = options.offset.saturating_add(bytes.len() as u64) >= total_bytes;

    Ok(ArtifactSlice {
        artifact_ref: artifact_ref.to_owned(),
        sha256: source.sha256.clone(),
        kind: source.content_kind,
        bytes,
        offset: options.offset,
        total_bytes,
        done,
        source,
    })
}
