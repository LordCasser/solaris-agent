"""Lock-free, zero-side-effect, point-in-time read-only SessionInspector handle."""

from pathlib import Path
from typing import Any, Sequence

from ..errors import ServiceError
from ..observation.artifacts import query_artifact_source, query_read_artifact
from ..observation.indexed_reads import (
    query_branches,
    query_message_summaries,
    query_messages_page,
    query_tool_facts_by_refs,
    query_turns,
)
from ..observation.usage import project_usage
from ..observation.views import (
    project_inspector_session_view,
    project_tool_facts,
    project_tool_value,
)
from ..storage.journal import Journal
from .timeline import list_safe_points as _list_safe_points


class SessionInspector:
    """100% lock-free, zero-side-effect point-in-time read-only handle over one persisted session.

    Holds a single pinned read-only ``Journal`` descriptor capped at ``snapshot_limit_offset``
    until ``close()`` is called. Does NOT register into ``AgentServer._open_sessions``, acquires
    no ``VolumeLock``, never repairs torn tails, and never writes or deletes ``index/``.
    """

    def __init__(
        self,
        *,
        session_id: str,
        journal: Journal,
        artifacts_dir: Path,
    ) -> None:
        self.session_id = session_id
        self._journal = journal
        self._artifacts_dir = artifacts_dir
        self._closed = False

    def _ensure_open(self) -> None:
        if self._closed:
            raise ServiceError("session-closed", 503)

    @property
    def closed(self) -> bool:
        return self._closed

    def view(self) -> dict[str, Any]:
        """Return the 11-field read-only ``InspectorSessionView`` (omits runtime ``implementation``)."""
        self._ensure_open()
        return project_inspector_session_view(
            journal=self._journal,
            session_id=self.session_id,
        )

    def conversations(self) -> list[dict[str, Any]]:
        """Return current active-branch conversation summaries."""
        self._ensure_open()
        return self.view()["conversations"]

    def branches(self) -> list[dict[str, Any]]:
        """Return deterministic topology of all active and frozen branches (0 journal body pread)."""
        self._ensure_open()
        return query_branches(self._journal)

    def turns(
        self,
        conversation_id: str | None = None,
        *,
        branch_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return committed turns of one conversation on the selected branch in physical admission order."""
        self._ensure_open()
        return query_turns(self._journal, conversation_id, branch_id=branch_id)

    def messages_page(
        self,
        query: dict[str, Any] | None = None,
        *,
        mode: str | None = None,
        limit: int | None = None,
        index: int | None = None,
        before: int | None = None,
        after: int | None = None,
        max_bytes: int | None = None,
        conversation_id: str | None = None,
        branch_id: str | None = None,
    ) -> dict[str, Any]:
        """Indexed O(log N + k) message pagination over the pinned read-only snapshot."""
        self._ensure_open()
        return query_messages_page(
            self._journal,
            query,
            mode=mode,
            limit=limit,
            index=index,
            before=before,
            after=after,
            max_bytes=max_bytes,
            conversation_id=conversation_id,
            branch_id=branch_id,
        )

    messagesPage = messages_page

    def message_summaries(
        self,
        options: dict[str, Any] | None = None,
        *,
        conversation_id: str | None = None,
        branch_id: str | None = None,
        roles: Sequence[str] | None = None,
        cursor: int | None = None,
        limit: int | None = None,
        max_preview_chars: int | None = None,
    ) -> dict[str, Any]:
        """Zero-body-pread lightweight message outline page."""
        self._ensure_open()
        return query_message_summaries(
            self._journal,
            options,
            conversation_id=conversation_id,
            branch_id=branch_id,
            roles=roles,
            cursor=cursor,
            limit=limit,
            max_preview_chars=max_preview_chars,
        )

    messageSummaries = message_summaries

    def tool_facts(
        self,
        conversation_id: str | None = None,
        *,
        turn_id: str | None = None,
        limit: int | None = None,
        cursor: int = 0,
        branch_id: str | None = None,
        include_arguments: bool = False,
    ) -> list[dict[str, Any]]:
        """Return committed tool call fact summaries on the selected branch."""
        self._ensure_open()
        return project_tool_facts(
            self._journal.records,
            conversation_id=conversation_id,
            turn_id=turn_id,
            limit=limit,
            cursor=cursor,
            branch_id=branch_id,
            include_arguments=include_arguments,
            artifacts_dir=self._artifacts_dir,
        )

    toolFacts = tool_facts

    def tool_facts_by_refs(
        self,
        call_refs: Sequence[str],
        options: dict[str, Any] | None = None,
        *,
        include_values: bool | None = None,
        include_arguments: bool | None = None,
        branch_id: str | None = None,
    ) -> dict[str, Any]:
        """Orthogonal O(k) batch lookup of tool facts by ``callRefs`` (max 256)."""
        self._ensure_open()
        return query_tool_facts_by_refs(
            self._journal,
            self._artifacts_dir,
            call_refs,
            options,
            include_values=include_values,
            include_arguments=include_arguments,
            branch_id=branch_id,
        )

    toolFactsByRefs = tool_facts_by_refs

    def tool_value(self, call_ref: str, *, branch_id: str | None = None) -> Any:
        """Read full tool evidence value for ``call_ref`` (optionally on a frozen branch)."""
        self._ensure_open()
        return project_tool_value(
            self._journal.records,
            self._artifacts_dir,
            call_ref,
            branch_id=branch_id,
        )

    toolValue = tool_value

    def artifact_source(
        self,
        artifact_ref: str,
        options: dict[str, Any] | None = None,
        *,
        branch_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Pure in-memory zero-disk-I/O provenance lookup for ``artifact_ref`` on the target branch."""
        self._ensure_open()
        return query_artifact_source(
            self._journal,
            self._artifacts_dir,
            artifact_ref,
            options,
            branch_id=branch_id,
        )

    artifactSource = artifact_source

    def read_artifact(
        self,
        artifact_ref: str,
        options: dict[str, Any] | None = None,
        *,
        branch_id: str | None = None,
        offset: int | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Controlled, branch-scoped, SHA-256-verified bounded slice read of one session artifact."""
        self._ensure_open()
        return query_read_artifact(
            self._journal,
            self._artifacts_dir,
            artifact_ref,
            options,
            branch_id=branch_id,
            offset=offset,
            limit=limit,
        )

    readArtifact = read_artifact

    def usage(
        self,
        *,
        conversation_id: str | None = None,
        turn_id: str | None = None,
        purpose: str | None = None,
    ) -> dict[str, Any]:
        """Aggregate committed 5-dim token usage across all physical branches (usage-statistics@0.4.0)."""
        self._ensure_open()
        return project_usage(
            self._journal.records,
            conversation_id=conversation_id,
            turn_id=turn_id,
            purpose=purpose,
            commit_seq=self._journal.seq,
        )

    def list_safe_points(
        self,
        *,
        branch_id: str | None = None,
        limit: int | None = None,
        cursor: int = 0,
    ) -> dict[str, Any]:
        """Return paginated quiescent safe points on the target branch."""
        self._ensure_open()
        return _list_safe_points(
            self._journal.records,
            branch_id=branch_id,
            limit=limit,
            cursor=cursor,
        )

    listSafePoints = list_safe_points

    def close(self) -> None:
        """Idempotently release the pinned read-only journal file descriptor."""
        if self._closed:
            return
        self._closed = True
        self._journal.close()

    def __enter__(self) -> "SessionInspector":
        return self

    def __exit__(self, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None:
        self.close()
