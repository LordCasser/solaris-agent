"""Centralized atomic delegation settlement helpers (Turn terminal, OTP DOWN, WUNTRACED, reclaim, QNX)."""

from typing import Any, Mapping

from ...records.conversation import (
    build_cancelled_pending_directive_tombstone,
    load_pending_directives,
    pending_directive_change,
)
from ...records.delegation import (
    OPEN_DELEGATION_STATUSES,
    build_cancelled_delegation_outcome,
    build_closed_delegation_outcome,
    build_paused_delegation_outcome,
    delegation_change,
    load_all_delegations,
    settle_delegation_record,
)


def build_turn_terminal_delegation_settlements(
    records: Mapping[str, Any],
    *,
    target_cid: str,
    target_turn_id: str,
    status: str,
    outcome: dict[str, Any],
    also_closing_target: bool = False,
    stamp: str,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Build atomic delegation settlement changes when ``(target_cid, target_turn_id)`` reaches a terminal state.

    Returns ``(changes, wait_graph_refs_to_remove)`` covering:
      1. The delegation bound to ``(target_cid, target_turn_id)`` -> ``status`` + ``outcome``
         (for ``ephemeral`` auto-close, this real terminal status takes precedence over ``closed``).
      2. When ``also_closing_target`` is True: any OTHER open delegations targeting ``target_cid``
         -> ``status: 'closed'`` (OTP ``DOWN``).
      3. QNX initiator cleanup: ``wait_graph`` mirror refs initiated by ``(target_cid, target_turn_id)``.
    """
    changes: list[dict[str, Any]] = []
    remove_refs: list[str] = []
    settled_refs: set[str] = set()

    all_dels = load_all_delegations(records, statuses=OPEN_DELEGATION_STATUSES)
    for d in all_dels:
        dref = d["delegationRef"]
        d_status = d.get("status")
        if d_status not in OPEN_DELEGATION_STATUSES:
            continue

        # Target's finishing turn settles its bound running delegation first.
        if (
            d.get("targetConversationId") == target_cid
            and d.get("targetTurnId") == target_turn_id
            and d_status == "running"
        ):
            upd = settle_delegation_record(d, status=status, outcome=outcome, settled_at=stamp)
            changes.append(delegation_change(upd))
            remove_refs.append(dref)
            settled_refs.add(dref)
            continue

        # QNX isolation: initiator turn finished -> drop its outbound wait_graph mirror edges.
        if (
            d.get("delegatorConversationId") == target_cid
            and d.get("delegatorTurnId") == target_turn_id
        ):
            remove_refs.append(dref)

    if also_closing_target:
        closed_outcome = build_closed_delegation_outcome("Target conversation closed.")
        for d in all_dels:
            dref = d["delegationRef"]
            if dref in settled_refs:
                continue
            if d.get("status") not in OPEN_DELEGATION_STATUSES:
                continue
            if d.get("targetConversationId") == target_cid:
                upd = settle_delegation_record(
                    d, status="closed", outcome=closed_outcome, settled_at=stamp
                )
                changes.append(delegation_change(upd))
                remove_refs.append(dref)
                settled_refs.add(dref)
            elif d.get("delegatorConversationId") == target_cid:
                remove_refs.append(dref)

    return changes, list(dict.fromkeys(remove_refs))


def build_pause_delegation_settlements(
    records: Mapping[str, Any],
    *,
    target_cid: str,
    pause_reason: str,
    pause_note: str | None = None,
    stamp: str,
) -> tuple[list[dict[str, Any]], list[str]]:
    """POSIX ``WUNTRACED``: settle running & selectively reclaim queued delegations targeting paused ``target_cid``.

    Preserves ordinary host ``followUp`` pending-directives untouched; cancels ONLY
    queued pending-directives carrying ``delegationRef``.
    """
    changes: list[dict[str, Any]] = []
    remove_refs: list[str] = []
    settled_refs: set[str] = set()
    outcome = build_paused_delegation_outcome(pause_reason, pause_note)

    all_dels = load_all_delegations(records, statuses=OPEN_DELEGATION_STATUSES)
    dels_by_ref = {d["delegationRef"]: d for d in all_dels}

    for d in all_dels:
        if d.get("targetConversationId") != target_cid:
            continue
        if d.get("status") != "running":
            continue
        dref = d["delegationRef"]
        upd = settle_delegation_record(
            d,
            status="paused",
            pause_reason=pause_reason,
            outcome=outcome,
            settled_at=stamp,
        )
        changes.append(delegation_change(upd))
        remove_refs.append(dref)
        settled_refs.add(dref)

    # Selective queued delegation reclaim: ONLY pending-directives carrying delegationRef.
    for pd in load_pending_directives(records, target_cid, only_queued=True):
        dref = pd.get("delegationRef")
        if not isinstance(dref, str) or not dref:
            continue
        changes.append(
            pending_directive_change(build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp))
        )
        d = dels_by_ref.get(dref)
        if d is not None and d.get("status") in OPEN_DELEGATION_STATUSES and dref not in settled_refs:
            upd = settle_delegation_record(
                d,
                status="paused",
                pause_reason=pause_reason,
                outcome=outcome,
                settled_at=stamp,
            )
            changes.append(delegation_change(upd))
            remove_refs.append(dref)
            settled_refs.add(dref)

    # Catch any orphan queued delegation targeting target_cid even if its pd was already absent.
    for d in all_dels:
        dref = d["delegationRef"]
        if dref in settled_refs:
            continue
        if d.get("targetConversationId") == target_cid and d.get("status") == "queued":
            upd = settle_delegation_record(
                d,
                status="paused",
                pause_reason=pause_reason,
                outcome=outcome,
                settled_at=stamp,
            )
            changes.append(delegation_change(upd))
            remove_refs.append(dref)
            settled_refs.add(dref)

    # Drop live outbound wait-graph mirror edges initiated by the pausing conversation
    # (do NOT settle them: delegator may later resume and re-register edges for its turn).
    for d in all_dels:
        dref = d["delegationRef"]
        if dref in settled_refs:
            continue
        if d.get("status") in OPEN_DELEGATION_STATUSES and d.get("delegatorConversationId") == target_cid:
            remove_refs.append(dref)

    return changes, list(dict.fromkeys(remove_refs))


def build_close_delegation_settlements(
    records: Mapping[str, Any],
    *,
    closing_cids: set[str],
    stamp: str,
    already_settled_refs: set[str] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """OTP ``DOWN``: settle all open delegations targeting any conversation in ``closing_cids`` as ``closed``."""
    skip = already_settled_refs or set()
    changes: list[dict[str, Any]] = []
    remove_refs: list[str] = []
    outcome = build_closed_delegation_outcome("Target conversation was closed.")

    for d in load_all_delegations(records, statuses=OPEN_DELEGATION_STATUSES):
        dref = d["delegationRef"]
        if d.get("status") not in OPEN_DELEGATION_STATUSES:
            continue
        if d.get("targetConversationId") in closing_cids and dref not in skip:
            upd = settle_delegation_record(d, status="closed", outcome=outcome, settled_at=stamp)
            changes.append(delegation_change(upd))
            remove_refs.append(dref)
        elif d.get("delegatorConversationId") in closing_cids:
            remove_refs.append(dref)

    return changes, list(dict.fromkeys(remove_refs))


def build_reclaimed_queued_delegation_settlements(
    records: Mapping[str, Any],
    reclaimed_pds: list[dict[str, Any]],
    *,
    stamp: str,
    already_settled_refs: set[str] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Settle open delegations whose queued ``pending-directive`` items were reclaimed as ``cancelled``."""
    skip = already_settled_refs or set()
    changes: list[dict[str, Any]] = []
    remove_refs: list[str] = []
    outcome = build_cancelled_delegation_outcome("Queued delegation was cancelled.")

    for pd in reclaimed_pds:
        dref = pd.get("delegationRef")
        if not isinstance(dref, str) or not dref or dref in skip:
            continue
        d = records.get(f"delegation:{dref}")
        if isinstance(d, dict) and d.get("status") in OPEN_DELEGATION_STATUSES:
            upd = settle_delegation_record(d, status="cancelled", outcome=outcome, settled_at=stamp)
            changes.append(delegation_change(upd))
            remove_refs.append(dref)
            skip = skip | {dref}

    return changes, remove_refs
