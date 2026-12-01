/** Complete canonical response view from one fixed snapshot (zero IAM). */
import { ServiceError } from '../errors/serviceError.js';
import type { ContentBlock } from '../llm/types.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import { parseSessionMeta, SESSION_META_KEY } from '../records/conversation.js';
import { isJsonObject } from '../util/json.js';

export type ResponseView = {
  readonly sessionId: string;
  readonly requestRef: string;
  readonly commitSeq: number;
  readonly model: string;
  readonly purpose: string;
  readonly conversationId: string | null;
  readonly text: string;
  readonly stop: 'stop' | 'tools' | 'length';
  readonly blocks: ContentBlock[];
};

export function projectResponseView(
  records: ReadonlyMap<string, unknown>,
  commitSeq: number,
  requestRef: string,
): ResponseView {
  if (typeof requestRef !== 'string' || requestRef === '') {
    throw new ServiceError('response-not-found', 404);
  }
  const meta = parseSessionMeta(records.get(SESSION_META_KEY));
  const metaView = getBranchMetaView(records);
  if (metaView?.readRequestResponse !== undefined) {
    const reqSlot = metaView.requestByRef(requestRef);
    if (reqSlot === undefined || !reqSlot.meta.hasResult) {
      throw new ServiceError('response-not-found', 404, { requestRef });
    }
    const shallow = metaView.readRequestResponse(requestRef);
    if (shallow === null) {
      throw new ServiceError('response-not-found', 404, { requestRef });
    }
    return {
      sessionId: meta.sessionId,
      requestRef,
      commitSeq,
      model: shallow.model,
      purpose: shallow.purpose,
      conversationId: shallow.conversationId,
      text: shallow.result.text,
      stop: shallow.result.stop,
      blocks: shallow.result.blocks,
    };
  }
  const request = records.get(`request:${requestRef}`);
  if (!isJsonObject(request)) {
    throw new ServiceError('response-not-found', 404, { requestRef });
  }
  const result = request.result;
  if (!isJsonObject(result) || typeof result.text !== 'string' || !Array.isArray(result.blocks)) {
    throw new ServiceError('response-not-found', 404, { requestRef });
  }
  const blocks: ContentBlock[] = result.blocks.map(b => {
    if (!isJsonObject(b) || (b.type !== 'text' && b.type !== 'reasoning') || typeof b.text !== 'string') {
      throw new ServiceError('corrupt-session', 503);
    }
    return { type: b.type, text: b.text };
  });
  const conversationId = isJsonObject(request.owner) && typeof request.owner.conversationId === 'string'
    ? request.owner.conversationId
    : null;
  return {
    sessionId: meta.sessionId,
    requestRef,
    commitSeq,
    model: String(request.model ?? ''),
    purpose: String(request.purpose ?? 'turn'),
    conversationId,
    text: result.text,
    stop: result.stop as 'stop' | 'tools' | 'length',
    blocks,
  };
}
