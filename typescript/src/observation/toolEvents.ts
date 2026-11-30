/** Tool call metadata event projection for session watch streams (zero IAM). */
import { parseCall, type CallRecord } from '../runtime/tools/records.js';
import { isJsonObject } from '../util/json.js';

export type ToolEvent = {
  readonly type: 'tool';
  readonly commitSeq: number;
  readonly conversationId: string;
  readonly turnId: string;
  readonly callRef: string;
  readonly name: string;
  readonly status: CallRecord['status'];
  readonly dispatchStarted: boolean;
  readonly interactionId?: string;
  readonly errorCode?: string;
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
    events.push({
      type: 'tool',
      commitSeq,
      conversationId: call.conversationId,
      turnId: call.turnId,
      callRef: call.callRef,
      name: call.name,
      status: call.status,
      dispatchStarted: call.dispatchStarted === true,
      ...(call.interactionId === undefined ? {} : { interactionId: call.interactionId }),
      ...(call.error?.code === undefined ? {} : { errorCode: call.error.code }),
    });
  }
  return events;
}
