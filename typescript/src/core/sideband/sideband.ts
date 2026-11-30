/** Three-stage `conversation.sideband` execution engine with 100% Prefix KV Cache reuse (Layer 3).
 *
 *  Stage 1 (`captureSnapshot`): captures closed `ContextUnit` boundary + staged backfills + exact
 *  `systemPrefix` and `lockedTools` from the target conversation without blocking foreground work.
 *  Stage 2 (`isolatedSample`): invokes the provider with exact `[systemPrefix, ...closedHistory,
 *  directivePrompt]`, keeps `tools: lockedTools` with `toolChoice: 'none'` (100% Prefix KV Cache hit),
 *  records `sideband:<cid>:<runId>`, `request:<ref>`, `attempt:<ref>:1` for Session token accounting
 *  while remaining strictly exempt from Tier 1 `TurnQuotaTracker` budgets.
 *  Stage 3 (`onComplete`): runs OUTSIDE `commitMutex` with a single-use `SidebandCommit` that seals
 *  immediately after `onComplete` returns; only the final CAS commit of staged changes executes under
 *  `commitMutex` (discarding all changes if conversation closed, branch moved, or `onComplete` throws). */
import type { ReasoningEffort } from '../../definitions/configOptions.js';
import type { SidebandToolsMode } from '../../definitions/profile.js';
import type { Provider, ProviderModel } from '../../definitions/provider.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelMessage, ProviderProtocol, Usage } from '../../llm/types.js';
import {
  sidebandChange,
  type CompactionViewRecord,
  type ConversationRecord,
  type SidebandRunRecord,
} from '../../records/conversation.js';
import type { Change } from '../../storage/journal.js';
import { newRef } from '../../util/ids.js';
import { clone } from '../../util/json.js';
import { now } from '../../util/time.js';
import {
  AttemptAborted,
  failedAttempt,
  pendingAttempt,
  runAttempt,
  succeededAttempt,
} from '../model/attempt.js';
import { computeContextBudget, type FrozenRequest, type RequestPurpose } from '../model/request.js';
import { resolveModelMessagesModalities } from '../tool/imageArtifact.js';
import { argumentViolation, type Schema } from '../tool/schema.js';
import { SidebandCommitController, type SidebandCommit, type SidebandSnapshot } from './commit.js';

export type SidebandSpec<TOutput = string> = {
  readonly kind: string;
  readonly directivePrompt: string | ((snapshot: SidebandSnapshot) => string);
  readonly outputSchema?: Record<string, unknown>;
  readonly model?: string;
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokens?: number;
  readonly toolsMode?: SidebandToolsMode;
  readonly signal?: AbortSignal;
  readonly onComplete?: (output: TOutput, commit: SidebandCommit) => void | Promise<void>;
};

export type SidebandOutcome<TOutput = string> = {
  readonly runId: string;
  readonly requestRef: string;
  readonly snapshotSeq: number;
  readonly commitSeq: number;
  readonly output: TOutput;
  readonly rawText: string;
  readonly committed: boolean;
  readonly usage?: Usage;
};

export type SidebandModelChoice = {
  readonly model: string;
  readonly wireModel: string;
  readonly provider: Provider;
  readonly entry: ProviderModel;
  readonly maxOutputTokens: number;
  readonly effort?: ReasoningEffort;
};

export type SidebandPort = {
  readonly conversationId: string;
  readonly protocol: ProviderProtocol;
  readonly sessionSignal: AbortSignal;
  readonly artifactsDir?: string;
  readonly streamIdleTimeoutMs?: number;
  readonly headroomTokens?: number;
  captureSnapshot(): SidebandSnapshot;
  resolveModel(
    overrideModel?: string,
    overrideMaxOutputTokens?: number,
    overrideEffort?: ReasoningEffort,
    kind?: string,
  ): SidebandModelChoice;
  resolveSecret(provider: Provider): Promise<string>;
  runWithCommitLock<T>(fn: () => Promise<T>): Promise<T>;
  currentConversation(): ConversationRecord | undefined;
  currentBranchId(): string;
  currentCompactionView(): CompactionViewRecord | null;
  commitChanges(changes: readonly Change[]): number;
  onSidebandStart(runId: string): void;
  onSidebandEnd(runId: string): void;
  onCommitted?(updatedConversation: ConversationRecord | null, committedView: CompactionViewRecord | null): void;
};

function combineSignals(a: AbortSignal, b?: AbortSignal): { signal: AbortSignal; cleanup: () => void } {
  if (b === undefined) return { signal: a, cleanup: () => {} };
  const controller = new AbortController();
  const abortFrom = (src: AbortSignal): void => {
    if (!controller.signal.aborted) controller.abort(src.reason);
  };
  if (a.aborted) {
    abortFrom(a);
    return { signal: controller.signal, cleanup: () => {} };
  }
  if (b.aborted) {
    abortFrom(b);
    return { signal: controller.signal, cleanup: () => {} };
  }
  const onA = (): void => abortFrom(a);
  const onB = (): void => abortFrom(b);
  a.addEventListener('abort', onA, { once: true });
  b.addEventListener('abort', onB, { once: true });
  return {
    signal: controller.signal,
    cleanup: () => {
      a.removeEventListener('abort', onA);
      b.removeEventListener('abort', onB);
    },
  };
}

function parseStructuredOutput(rawText: string, schema: Record<string, unknown>): unknown {
  let trimmed = rawText.trim();
  if (trimmed.startsWith('```')) {
    const firstNl = trimmed.indexOf('\n');
    const lastFence = trimmed.lastIndexOf('```');
    if (firstNl > 0 && lastFence > firstNl) {
      trimmed = trimmed.slice(firstNl + 1, lastFence).trim();
    }
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch {
    throw new ServiceError('invalid-sideband-output', 422, { reason: 'invalid-json' });
  }
  const violation = argumentViolation(schema as Schema, parsed, 'output', '$');
  if (violation !== null) {
    throw new ServiceError('invalid-sideband-output', 422, {
      field: violation.field,
      expected: violation.expected,
      message: violation.message,
    });
  }
  return clone(parsed);
}

/** Deterministically fold historical `toolCalls` and `role: 'tool'` receipts into plain text messages
 *  when `toolsMode === 'disabled'` so Anthropic & OpenAI wire protocols never reject tool blocks without `tools`.
 *  Always strips `responseRef`/`index`/`blocks`/`synthetic` from rewritten assistant messages so Journal response encoding remains sound. */
export function foldToolHistoryToPlainText(messages: readonly ModelMessage[]): ModelMessage[] {
  const callNameById = new Map<string, string>();
  const folded: ModelMessage[] = [];
  for (const message of messages) {
    if (message.role === 'assistant' && message.toolCalls !== undefined && message.toolCalls.length > 0) {
      const segments: string[] = [];
      if (message.content.trim().length > 0) {
        segments.push(message.content);
      }
      for (const tc of message.toolCalls) {
        callNameById.set(tc.id, tc.name);
        segments.push(`[tool_call ${tc.name} id=${tc.id}] ${tc.arguments}`);
      }
      folded.push({
        role: 'assistant',
        content: segments.join('\n'),
      });
      continue;
    }
    if (message.role === 'tool') {
      const toolName = callNameById.get(message.callId);
      const header = toolName !== undefined
        ? `[tool_result ${toolName} id=${message.callId}${message.isError ? ' error=true' : ''}]`
        : `[tool_result id=${message.callId}${message.isError ? ' error=true' : ''}]`;
      const foldedText = message.content.length > 0 ? `${header}\n${message.content}` : header;
      const imageParts = (message.parts ?? []).filter(p => p.type === 'image');
      if (imageParts.length > 0) {
        folded.push({
          role: 'user',
          content: foldedText,
          parts: [{ type: 'text', text: foldedText }, ...imageParts],
        });
      } else {
        folded.push({
          role: 'user',
          content: foldedText,
        });
      }
      continue;
    }
    folded.push(message);
  }
  return folded;
}

/** Execute the 3-stage non-intrusive sideband sampling pipeline against one conversation. */
export async function runConversationSideband<TOutput = string>(
  port: SidebandPort,
  spec: SidebandSpec<TOutput>,
): Promise<SidebandOutcome<TOutput>> {
  const toolsMode: SidebandToolsMode = spec.toolsMode ?? 'inherit';
  if (toolsMode !== 'inherit' && toolsMode !== 'disabled') {
    throw new ServiceError('invalid-input', 400, { field: 'toolsMode' });
  }
  const { signal, cleanup } = combineSignals(port.sessionSignal, spec.signal);
  const runId = newRef();
  const requestRef = newRef();
  const startedAt = now();

  const initialConv = port.currentConversation();
  if (initialConv === undefined) {
    cleanup();
    throw new ServiceError('conversation-not-found', 404, { conversationId: port.conversationId });
  }
  if (signal.aborted) {
    cleanup();
    throw new ServiceError('cancelled');
  }

  port.onSidebandStart(runId);
  try {
    // Stage 1: Non-blocking point-in-time snapshot of closed context units & exact KV prefix.
    const snapshot = port.captureSnapshot();
    const promptText = typeof spec.directivePrompt === 'function'
      ? spec.directivePrompt(snapshot)
      : spec.directivePrompt;
    if (typeof promptText !== 'string' || promptText.trim().length === 0) {
      throw new ServiceError('invalid-input', 400, { reason: 'empty-sideband-prompt' });
    }

    const modelChoice = port.resolveModel(spec.model, spec.maxOutputTokens, spec.effort, spec.kind);
    const historyMessages = toolsMode === 'disabled'
      ? foldToolHistoryToPlainText(snapshot.messages)
      : snapshot.messages;
    const messages: ModelMessage[] = [
      ...historyMessages,
      { role: 'user', content: promptText },
    ];
    const hasTools = toolsMode === 'inherit' && snapshot.lockedTools.length > 0;
    const purpose: RequestPurpose = spec.kind === 'compaction' ? 'compaction' : 'sideband';
    const budget = computeContextBudget({
      entry: modelChoice.entry,
      maxOutputTokens: modelChoice.maxOutputTokens,
      headroomOverride: port.headroomTokens,
      messages,
      ...(hasTools ? { tools: snapshot.lockedTools, toolChoice: 'none' as const } : {}),
      ...(modelChoice.effort === undefined ? {} : { effort: modelChoice.effort }),
    });

    const requestRecord: FrozenRequest = {
      requestRef,
      purpose,
      owner: {
        conversationId: snapshot.conversationId,
        branchId: snapshot.branchId,
        sidebandRunId: runId,
      },
      model: modelChoice.model,
      wireModel: modelChoice.wireModel,
      providerId: modelChoice.provider.id,
      maxOutputTokens: modelChoice.maxOutputTokens,
      ...(modelChoice.effort === undefined ? {} : { effort: modelChoice.effort }),
      messages,
      ...(hasTools ? { tools: snapshot.lockedTools, toolChoice: 'none' as const } : {}),
      ...(spec.outputSchema === undefined
        ? {}
        : {
            responseFormat: {
              type: 'json_schema' as const,
              name: spec.kind.replace(/[^A-Za-z0-9_-]/g, '_') || 'sideband_output',
              schema: clone(spec.outputSchema),
            },
          }),
      budget,
      compactionViewId: snapshot.activeCompactionView?.viewId ?? null,
      createdAt: startedAt,
    };

    const runningRun: SidebandRunRecord = {
      runId,
      conversationId: snapshot.conversationId,
      branchId: snapshot.branchId,
      kind: spec.kind,
      snapshotSeq: snapshot.snapshotSeq,
      requestRef,
      status: 'running',
      createdAt: startedAt,
    };

    const pending = pendingAttempt();
    await port.runWithCommitLock(async () => {
      port.commitChanges([
        sidebandChange(runningRun),
        { id: `request:${requestRef}`, value: requestRecord },
        { id: `attempt:${requestRef}:1`, value: pending },
      ]);
    });

    // Stage 2: Isolated model sampling (concurrent with foreground, exempt from Tier 1 turn quotas).
    const secret = await port.resolveSecret(modelChoice.provider);
    const supportsImage = (modelChoice.entry.inputModalities ?? ['text']).includes('image');
    let result;
    try {
      result = await runAttempt(port.protocol, modelChoice.provider, requestRecord, secret, {
        signal,
        streamIdleTimeoutMs: port.streamIdleTimeoutMs,
        outbound: visible => ({
          ...visible,
          messages: resolveModelMessagesModalities(visible.messages, supportsImage, port.artifactsDir),
        }),
      });
    } catch (error) {
      const code = error instanceof AttemptAborted
        ? (error.reason === 'deadline' ? 'deadline' : 'cancelled')
        : error instanceof ModelError || error instanceof ServiceError
          ? error.code
          : 'model-failed';
      const failedRun: SidebandRunRecord = {
        ...runningRun,
        status: code === 'cancelled' ? 'cancelled' : 'failed',
        finishedAt: now(),
      };
      try {
        await port.runWithCommitLock(async () => {
          port.commitChanges([
            sidebandChange(failedRun),
            { id: `attempt:${requestRef}:1`, value: failedAttempt(code, pending.startedAt, error) },
          ]);
        });
      } catch {
        // Best effort attempt persistence if session is closing.
      }
      if (error instanceof AttemptAborted) {
        throw new ServiceError(error.reason === 'deadline' ? 'deadline' : 'cancelled');
      }
      throw error;
    }

    const completedRequest: FrozenRequest = {
      ...requestRecord,
      result: {
        text: result.text,
        blocks: result.blocks ?? (result.text === '' ? [] : [{ type: 'text', text: result.text }]),
        stop: result.stop,
      },
    };
    const succeeded = succeededAttempt(result, pending.startedAt);

    let parsedOutput: TOutput;
    try {
      parsedOutput = (
        spec.outputSchema === undefined
          ? result.text
          : parseStructuredOutput(result.text, spec.outputSchema)
      ) as TOutput;
    } catch (error) {
      await port.runWithCommitLock(async () => {
        port.commitChanges([
          sidebandChange({ ...runningRun, status: 'failed', finishedAt: now() }),
          { id: `request:${requestRef}`, value: completedRequest },
          { id: `attempt:${requestRef}:1`, value: succeeded },
        ]);
      });
      throw error;
    }

    // Stage 3: Single-use sealed `onComplete` executed OUTSIDE commitMutex (prevents host reentrancy deadlocks!),
    // followed by atomic CAS persistence under commitMutex.
    const controller = new SidebandCommitController(
      snapshot,
      () => port.currentBranchId(),
      () => port.currentCompactionView(),
    );
    try {
      if (spec.onComplete !== undefined) {
        await spec.onComplete(parsedOutput, controller.handle);
      }
    } finally {
      controller.seal();
    }

    let committed = false;
    let commitSeq = 0;
    await port.runWithCommitLock(async () => {
      const liveConv = port.currentConversation();
      const liveBranch = port.currentBranchId();
      const liveView = port.currentCompactionView();
      const staged = controller.buildChanges(liveConv, liveBranch, liveView);

      const baseChanges: Change[] = [
        sidebandChange({ ...runningRun, status: 'completed', finishedAt: now() }),
        { id: `request:${requestRef}`, value: completedRequest },
        { id: `attempt:${requestRef}:1`, value: succeeded },
      ];
      if (staged !== null && staged.changes.length > 0) {
        commitSeq = port.commitChanges([...baseChanges, ...staged.changes]);
        committed = true;
        port.onCommitted?.(staged.updatedConversation, staged.committedView);
      } else {
        commitSeq = port.commitChanges(baseChanges);
      }
    });

    return {
      runId,
      requestRef,
      snapshotSeq: snapshot.snapshotSeq,
      commitSeq,
      output: parsedOutput,
      rawText: result.text,
      committed,
      ...(result.usage === undefined ? {} : { usage: result.usage }),
    };
  } finally {
    cleanup();
    port.onSidebandEnd(runId);
  }
}
