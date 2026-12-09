"""Public ConversationHandle bound to one conversationId inside a Session."""

from __future__ import annotations

from typing import Any, Sequence

from ..errors import ServiceError
from ..observation.indexed_reads import (
    query_message_summaries,
    query_messages_page,
    query_tool_facts_by_refs,
)
from ..observation.views import (
    project_conversation_activity,
    project_last_response,
)
from ..observation.watch import WatchOptions, WatchStream
from ..records.conversation import load_conversation_messages
from ..runtime.context.selection import UNSET_BINDING_FIELD
from ..util.json_copy import clone


class ConversationHandle:
    """Public handle bound to one ``conversationId`` inside a ``Session``."""

    def __init__(self, session: Any, conversation_id: str) -> None:
        self._session = session
        self.id = conversation_id

    def record(self) -> dict[str, Any]:
        self._session._ensure_open()
        rec = self._session.get_conversation(self.id)
        if rec is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": self.id})
        return rec

    def messages(self) -> list[dict[str, Any]]:
        self._session._ensure_open()
        return clone(load_conversation_messages(self._session._journal.records, self.id))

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
        branch_id: str | None = None,
    ) -> dict[str, Any]:
        """Indexed range pagination fixed to this conversation."""
        self._session._ensure_open()
        return query_messages_page(
            self._session._journal,
            query,
            mode=mode,
            limit=limit,
            index=index,
            before=before,
            after=after,
            max_bytes=max_bytes,
            branch_id=branch_id,
            scoped_conversation_id=self.id,
        )

    messagesPage = messages_page

    def message_summaries(
        self,
        options: dict[str, Any] | None = None,
        *,
        branch_id: str | None = None,
        roles: Sequence[str] | None = None,
        cursor: int | None = None,
        limit: int | None = None,
        max_preview_chars: int | None = None,
    ) -> dict[str, Any]:
        """Zero-body-pread lightweight outline page fixed to this conversation."""
        self._session._ensure_open()
        return query_message_summaries(
            self._session._journal,
            options,
            branch_id=branch_id,
            roles=roles,
            cursor=cursor,
            limit=limit,
            max_preview_chars=max_preview_chars,
            scoped_conversation_id=self.id,
        )

    messageSummaries = message_summaries

    def tool_facts_by_refs(
        self,
        call_refs: Sequence[str],
        options: dict[str, Any] | None = None,
        *,
        include_values: bool | None = None,
        include_arguments: bool | None = None,
        branch_id: str | None = None,
    ) -> dict[str, Any]:
        """Orthogonal O(k) batch lookup of tool facts scoped strictly to this conversation."""
        self._session._ensure_open()
        return query_tool_facts_by_refs(
            self._session._journal,
            self._session.artifacts_dir,
            call_refs,
            options,
            include_values=include_values,
            include_arguments=include_arguments,
            branch_id=branch_id,
            scoped_conversation_id=self.id,
        )

    toolFactsByRefs = tool_facts_by_refs

    def turns(self, *, branch_id: str | None = None) -> list[dict[str, Any]]:
        return self._session.turns(self.id, branch_id=branch_id)

    def activity(self) -> dict[str, Any]:
        self._session._ensure_open()
        drv = self._session.drivers.get(self.id)
        return project_conversation_activity(
            self._session._journal.records,
            self.id,
            live_phase=drv.phase if drv else None,
        )

    def context(self) -> dict[str, Any]:
        return self._session.context(self.id)

    def context_budget(self) -> dict[str, Any]:
        return self._session.context_budget(self.id)

    def response(self) -> dict[str, Any] | None:
        self._session._ensure_open()
        return project_last_response(self._session._journal.records, self.id)

    def task_board(self) -> dict[str, Any] | None:
        return self._session.task_board(self.id)

    taskBoard = task_board

    def watch(
        self,
        options: WatchOptions | dict[str, Any] | None = None,
        *,
        include_types: Sequence[str] | None = None,
        exclude_types: Sequence[str] | None = None,
        max_queue_items: int | None = None,
        max_queue_bytes: int | None = None,
        coalesce_deltas: bool | None = None,
    ) -> WatchStream:
        """Subscribe to a bounded ``WatchStream`` scoped strictly to this conversation."""
        return self._session._watch_scoped(
            options,
            include_types=include_types,
            exclude_types=exclude_types,
            max_queue_items=max_queue_items,
            max_queue_bytes=max_queue_bytes,
            coalesce_deltas=coalesce_deltas,
            scoped_conversation_id=self.id,
        )

    def list_tools(
        self,
        filter: dict[str, Any] | None = None,
        *,
        owner: str | None = None,
        kind: str | None = None,
        group: str | None = None,
    ) -> list[dict[str, Any]]:
        return self._session.list_tools(
            self.id,
            filter,
            owner=owner,
            kind=kind,
            group=group,
        )

    listTools = list_tools

    async def steer(self, behaviors_or_content: str | list[dict[str, Any]], *, request_id: str | None = None) -> dict[str, Any]:
        behaviors = (
            [{"type": "message", "content": behaviors_or_content}]
            if isinstance(behaviors_or_content, str)
            else behaviors_or_content
        )
        return await self.directive("steer", behaviors, request_id=request_id)

    async def interrupt(
        self,
        behaviors: list[dict[str, Any]] | None = None,
        *,
        request_id: str | None = None,
        cancel_running_tools: bool = False,
        reclaim_queued_inputs: bool = False,
    ) -> dict[str, Any]:
        return await self.directive(
            "interrupt",
            [] if behaviors is None else behaviors,
            request_id=request_id,
            cancel_running_tools=cancel_running_tools,
            reclaim_queued_inputs=reclaim_queued_inputs,
        )

    async def when_idle(self, *, timeout_s: float | None = None) -> None:
        await self._session.when_conversation_idle(self.id, timeout_s=timeout_s)

    async def submit(self, content: str | list[dict[str, Any]], *, request_id: str | None = None) -> dict[str, Any]:
        return await self._session.directive(
            "followUp",
            [{"type": "message", "content": content}],
            conversation_id=self.id,
            request_id=request_id,
        )

    async def directive(
        self,
        control: str,
        behaviors: list[dict[str, Any]],
        *,
        request_id: str | None = None,
        cancel_running_tools: bool = False,
        cascade_children: bool = True,
        reclaim_queued_inputs: bool | None = None,
    ) -> dict[str, Any]:
        return await self._session.directive(
            control,
            behaviors,
            conversation_id=self.id,
            request_id=request_id,
            cancel_running_tools=cancel_running_tools,
            cascade_children=cascade_children,
            reclaim_queued_inputs=reclaim_queued_inputs,
        )

    async def cancel(
        self,
        *,
        cascade_children: bool = True,
        reclaim_queued_inputs: bool = True,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return await self._session.directive(
            "cancel",
            [],
            conversation_id=self.id,
            request_id=request_id,
            cascade_children=cascade_children,
            reclaim_queued_inputs=reclaim_queued_inputs,
        )

    async def resume(self) -> dict[str, Any]:
        return await self._session.resume(self.id)

    async def compact(
        self,
        *,
        focus: str | None = None,
        prompt: str | None = None,
        model: str | None = None,
        tools_mode: str | None = None,
        max_output_tokens: int | None = None,
        effort: str | None = None,
    ) -> dict[str, Any] | None:
        return await self._session.compact(
            conversation_id=self.id,
            focus=focus,
            prompt=prompt,
            model=model,
            tools_mode=tools_mode,
            max_output_tokens=max_output_tokens,
            effort=effort,
        )

    async def post_to_inbox(
        self,
        *,
        source: str,
        content: str,
        data: Any = None,
        artifact_refs: list[str] | None = None,
        coalesce_key: str | None = None,
        request_id: str | None = None,
        wake: str = "always",
    ) -> dict[str, Any]:
        return await self._session.post_to_inbox(
            source=source,
            content=content,
            conversation_id=self.id,
            data=data,
            artifact_refs=artifact_refs,
            coalesce_key=coalesce_key,
            request_id=request_id,
            wake=wake,
        )

    async def sideband(
        self,
        *,
        directive_prompt: str,
        model: str | None = None,
        effort: str | None = None,
        max_output_tokens: int | None = None,
        output_schema: dict[str, Any] | None = None,
        tools_mode: str = "inherit",
        on_complete: Any = None,
    ) -> dict[str, Any]:
        return await self._session.run_sideband_for(
            self.id,
            directive_prompt=directive_prompt,
            model=model,
            effort=effort,
            max_output_tokens=max_output_tokens,
            output_schema=output_schema,
            tools_mode=tools_mode,
            on_complete=on_complete,
        )

    async def probe(
        self,
        *,
        prompt: str,
        model: str | None = None,
        effort: str | None = None,
        max_output_tokens: int | None = None,
        output_schema: dict[str, Any] | None = None,
        tools_mode: str = "inherit",
    ) -> dict[str, Any]:
        """Pure read-only sideband inspection (zero writeback)."""
        return await self._session.run_sideband_for(
            self.id,
            directive_prompt=prompt,
            purpose="probe",
            model=model,
            effort=effort,
            max_output_tokens=max_output_tokens,
            output_schema=output_schema,
            tools_mode=tools_mode,
            on_complete=None,
        )

    async def terminate(self) -> dict[str, Any]:
        return await self._session.conversations.terminate(self.id)

    async def configure(
        self,
        patch: dict[str, Any] | None = None,
        *,
        model: Any = UNSET_BINDING_FIELD,
        effort: Any = UNSET_BINDING_FIELD,
        max_output_tokens: Any = UNSET_BINDING_FIELD,
    ) -> dict[str, Any]:
        """Configure ``model``/``effort``/``maxOutputTokens`` at a safe boundary without waking paused or starting ghost turns."""
        return await self._session.conversations.configure(
            self.id,
            patch,
            model=model,
            effort=effort,
            max_output_tokens=max_output_tokens,
        )
