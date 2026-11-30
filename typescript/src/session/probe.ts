/** Read-only `conversation.probe` convenience wrapper over `conversation.sideband` (Layer 3). */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import type { SidebandToolsMode } from '../definitions/profile.js';
import { runConversationSideband, type SidebandOutcome, type SidebandPort } from '../core/sideband/sideband.js';

export type ProbeOptions = {
  readonly prompt: string;
  readonly outputSchema?: Record<string, unknown>;
  readonly model?: string;
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokens?: number;
  readonly toolsMode?: SidebandToolsMode;
  readonly signal?: AbortSignal;
};

export type ProbeResult<TOutput = string> = {
  readonly output: TOutput;
  readonly rawText: string;
  readonly snapshotSeq: number;
  readonly requestRef: string;
  readonly usage?: SidebandOutcome<TOutput>['usage'];
};

/** Perform a read-only sideband inspection of a conversation without mutating conversation history. */
export async function runConversationProbe<TOutput = string>(
  port: SidebandPort,
  options: ProbeOptions,
): Promise<ProbeResult<TOutput>> {
  const outcome = await runConversationSideband<TOutput>(port, {
    kind: 'probe',
    directivePrompt: options.prompt,
    ...(options.outputSchema === undefined ? {} : { outputSchema: options.outputSchema }),
    ...(options.model === undefined ? {} : { model: options.model }),
    ...(options.effort === undefined ? {} : { effort: options.effort }),
    ...(options.maxOutputTokens === undefined ? {} : { maxOutputTokens: options.maxOutputTokens }),
    ...(options.toolsMode === undefined ? {} : { toolsMode: options.toolsMode }),
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  });
  return {
    output: outcome.output,
    rawText: outcome.rawText,
    snapshotSeq: outcome.snapshotSeq,
    requestRef: outcome.requestRef,
    ...(outcome.usage === undefined ? {} : { usage: outcome.usage }),
  };
}
