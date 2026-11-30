/** Built-in `conversation_ask` non-intrusive sideband consultation with double-ended synthetic trace (Layer 3). */
import { ServiceError } from '../../../errors/serviceError.js';
import type { ConversationRecord } from '../../../records/conversation.js';
import { isJsonObject } from '../../../util/json.js';
import type { SidebandOutcome, SidebandSpec } from '../../sideband/sideband.js';

export type AskArguments = {
  readonly targetId: string;
  readonly question: string;
};

export function parseAskArguments(value: unknown): AskArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments');
  if (typeof value.targetId !== 'string' || value.targetId.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  if (typeof value.question !== 'string' || value.question.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  return {
    targetId: value.targetId.trim(),
    question: value.question.trim(),
  };
}

export type AskPort = {
  readonly callerId: string;
  readonly signal: AbortSignal;
  getConversation(conversationId: string): ConversationRecord | undefined;
  runSideband(targetId: string, spec: SidebandSpec<string>): Promise<SidebandOutcome<string>>;
};

/** Consult another conversation in the same tree without interrupting its active turn.
 *
 *  Leaves a paired `conversation_consulted` synthetic exchange on the target via
 *  `commit.recordSyntheticExchange` (written directly if target is idle/paused, or staged
 *  in `stagedBackfills` for the next BoundaryCommit if target is active). */
export async function runConversationAsk(args: AskArguments, port: AskPort): Promise<Record<string, unknown>> {
  if (args.targetId === port.callerId) {
    throw new ServiceError('self-target-forbidden', 400, { conversationId: args.targetId });
  }
  const target = port.getConversation(args.targetId);
  if (target === undefined) {
    throw new ServiceError('conversation-not-found', 404, { conversationId: args.targetId });
  }
  const targetWasClosed = target.lifecycle === 'closed';

  const prompt =
    `<peer_consultation from="${port.callerId}">\n`
    + `Answer the following read-only question using your current conversation context. `
    + `Do not invoke tools. Be concise and factual.\n\n`
    + `Question: ${args.question}\n`
    + `</peer_consultation>`;

  const outcome = await port.runSideband(args.targetId, {
    kind: 'ask',
    directivePrompt: prompt,
    signal: port.signal,
    ...(targetWasClosed
      ? {}
      : {
          onComplete: (answer, commit) => {
            const live = port.getConversation(args.targetId);
            if (live === undefined || live.lifecycle === 'closed') return;
            commit.recordSyntheticExchange({
              kind: 'conversation_consulted',
              arguments: {
                fromConversationId: port.callerId,
                question: args.question,
              },
              result: {
                answer,
                snapshotSeq: commit.snapshot.snapshotSeq,
              },
            });
          },
        }),
  });

  return {
    targetId: args.targetId,
    answer: outcome.output,
    snapshotSeq: outcome.snapshotSeq,
    requestRef: outcome.requestRef,
  };
}
