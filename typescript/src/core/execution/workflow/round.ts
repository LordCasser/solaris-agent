/** One frozen model round of an investigation: history, attempt, tool batch.

    The round is the shared tool-loop shape of a program-created investigation:
    it freezes the investigation's own history with its locked tool schemas,
    registers the attempt before dispatch, and either keeps a plain text stop
    with the runtime completion feedback or runs the received tool batch.
    Failures map to the workflow's own terminal policy, so an investigation
    never decides the admitted input's status by itself. */
import { ServiceError } from '../../../errors/serviceError.js';
import type { ModelResult } from '../../../llm/types.js';
import { expired } from '../../../util/time.js';
import { isJsonObject } from '../../../util/json.js';
import { buildInteractiveMessages } from '../../context/messages.js';
import { buildRequest, requestAttribution } from '../../model/request.js';
import type { FrozenRequest } from '../../model/request.js';
import { runToolBatch } from '../../tool/batch.js';
import type { ToolChain } from '../../tool/batch.js';
import { END_FEEDBACK } from '../../tool/end.js';
import { cancelledAttempt, dispatchAttempt } from '../dispatch.js';
import type { Investigation } from './investigation.js';
import { appendChange } from './investigation.js';
import type { WorkflowPort } from './port.js';

/** Freeze and persist the investigation's next request over its whole history.

    Every round of an investigation is its main answer, sampled in the
    investigation's own conversation and turn but owned by the admitted input
    that started it. */
function freeze(port: WorkflowPort, carrier: Investigation): { requestRef: string; record: FrozenRequest } {
  const messages = buildInteractiveMessages(carrier.messages);
  const config = carrier.binding.configuration;
  const attribution = requestAttribution(port.channel.kind, 'answer', port.requestId, carrier.conversation);
  const frozen = buildRequest(config, carrier.binding.model, messages, attribution, carrier.modelTools);
  port.persistRequest(frozen.ref, frozen.record);
  return { requestRef: frozen.ref, record: frozen.record };
}

/** Send one frozen request once; null means this investigation round is over.

    The round checks its own `execute` authority before the call, so a refusal is
    one dispatch fact among the others; its deadline is checked once for the whole
    round instead, and a cancelled attempt closes as stop-unknown. */
async function send(port: WorkflowPort, carrier: Investigation, frozen: { requestRef: string; record: FrozenRequest }): Promise<ModelResult | null> {
  return await dispatchAttempt({
    request: frozen.record,
    protocol: port.protocol,
    provider: carrier.binding.provider,
    deadlineAt: port.deadline(),
    signal: port.signal,
    secret: () => port.secretFor(carrier.binding),
    record: attempt => port.recordAttempt(frozen.requestRef, attempt),
    check: () => port.check('execute'),
  }, {
    recordsUnsent: true,
    keepsCause: true,
    deadlineFirst: false,
    settlesUnknown: true,
    fail: code => {
      if (code === 'authorization-unavailable') port.block(code);
      else port.fail(code);
    },
    cancel: (startedAt, error) => port.recordAttempt(frozen.requestRef, cancelledAttempt(startedAt, error)),
  });
}

/** Keep one plain-text stop and append the runtime completion feedback. */
function rememberPlainText(port: WorkflowPort, carrier: Investigation, text: string): void {
  const base = carrier.messages.length;
  const conversation = carrier.conversation;
  port.append([
    appendChange(conversation, base, { role: 'assistant', content: text }, port.requestId, conversation.turnId),
    appendChange(conversation, base + 1, { role: 'user', content: END_FEEDBACK }, port.requestId, conversation.turnId),
  ]);
}

/** Charge one model round against a declared `maxModelCalls` ceiling.

    The count is this investigation's own committed assistant messages, so it
    reads the same before and after a restart instead of resetting with an
    in-memory counter. A channel that declares no ceiling stays unbounded; a
    declared one ends the round instead of letting a missing-`end` correction
    cycle, or a loop where `end` is never authorized, run forever. */
function chargeModelCall(port: WorkflowPort, carrier: Investigation): void {
  const ceiling = port.channel.limits.maxModelCalls;
  if (ceiling === undefined) return;
  if (carrier.messages.filter(message => message.role === 'assistant').length >= ceiling) {
    throw new ServiceError('model-limit');
  }
}

/** How many tool calls this investigation's own turn already committed.

    The count is read from committed call records, so it survives a restart
    instead of resetting with an in-memory batch counter. */
function committedCalls(port: WorkflowPort, carrier: Investigation): number {
  let used = 0;
  for (const [id, value] of port.records) {
    if (!id.startsWith('call:')) continue;
    if (isJsonObject(value) && value.turnId === carrier.conversation.turnId) used += 1;
  }
  return used;
}

/** Run one frozen round; true keeps the investigation loop going.

    A round whose own deadline passed closes the input with `deadline` before
    any request is frozen: a loop round's deadline bounds the whole round, so
    no model call may start past it. */
export async function runRound(port: WorkflowPort, carrier: Investigation, chain: ToolChain): Promise<boolean> {
  if (expired(port.deadline())) {
    port.fail('deadline');
    return false;
  }
  chargeModelCall(port, carrier);
  const frozen = freeze(port, carrier);
  const result = await send(port, carrier, frozen);
  if (result === null) return false;
  if ((result.toolCalls?.length ?? 0) === 0) {
    rememberPlainText(port, carrier, result.text);
    return true;
  }
  const outcome = await runToolBatch(chain, port.signal, result.toolCalls ?? [], committedCalls(port, carrier));
  return !outcome.done;
}