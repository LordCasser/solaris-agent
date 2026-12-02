/** Tool call metadata event projection for session watch streams (zero IAM, strictly bounded). */
import { inspectRawArguments } from '../runtime/tools/arguments.js';
import {
  parseCall,
  projectToolScheduleView,
  resolveCallId,
  type CallRecord,
  type ToolScheduleView,
} from '../runtime/tools/records.js';
import { clone, isJsonObject } from '../util/json.js';

/** Maximum UTF-8 byte length of inline `rawArguments` attached to a `WatchEvent(type: 'tool')`. */
export const MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES = 4096;

export type ToolEvent = {
  readonly type: 'tool';
  readonly commitSeq: number;
  readonly conversationId: string;
  readonly turnId: string;
  readonly requestId: string;
  readonly callRef: string;
  readonly callId?: string;
  readonly name: string;
  readonly status: CallRecord['status'];
  readonly dispatchStarted: boolean;
  readonly interactionId?: string;
  readonly errorCode?: string;
  readonly error?: CallRecord['error'];
  readonly effectUncertain?: boolean;
  readonly argumentsBytes?: number;
  readonly rawArguments?: string;
  readonly argumentsOversized?: boolean;
  readonly schedule?: ToolScheduleView;
};

export function extractToolEvents(
  records: ReadonlyMap<string, unknown>,
  commitSeq: number,
  changedIds?: readonly string[],
  conversationId?: string,
): ToolEvent[] {
  const targetKeys = changedIds === undefined
    ? [...records.keys()].filter(k => k.startsWith('call:'))
    : changedIds.filter(k => k.startsWith('call:'));
  const events: ToolEvent[] = [];
  for (const key of targetKeys) {
    const raw = records.get(key);
    if (!isJsonObject(raw)) continue;
    const call = parseCall(key.slice('call:'.length), raw);
    if (conversationId !== undefined && call.conversationId !== conversationId) continue;

    const callId = resolveCallId(call);
    const argsInfo = inspectRawArguments(call.rawArguments);
    const schedule = projectToolScheduleView(call.schedule);

    events.push({
      type: 'tool',
      commitSeq,
      conversationId: call.conversationId,
      turnId: call.turnId,
      requestId: call.requestId,
      callRef: call.callRef,
      ...(callId === undefined ? {} : { callId }),
      name: call.name,
      status: call.status,
      dispatchStarted: call.dispatchStarted === true,
      ...(call.interactionId === undefined ? {} : { interactionId: call.interactionId }),
      ...(call.error?.code === undefined ? {} : { errorCode: call.error.code }),
      ...(call.error === undefined ? {} : { error: clone(call.error) }),
      ...(call.effectUncertain === undefined ? {} : { effectUncertain: call.effectUncertain }),
      argumentsBytes: argsInfo.argumentsBytes,
      ...(argsInfo.kind === 'inline' && argsInfo.argumentsBytes <= MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES
        ? { rawArguments: argsInfo.rawArguments }
        : {}),
      ...(argsInfo.kind === 'oversized' ? { argumentsOversized: true as const } : {}),
      ...(schedule === undefined ? {} : { schedule }),
    });
  }
  return events;
}
