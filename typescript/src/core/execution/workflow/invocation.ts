/** An invocation-bound view; it owns eligibility, never checkpoint or Journal state. */
import { ServiceError } from '../../../errors/serviceError.js';
import { attemptKey } from '../../../records/attempt.js';
import { isJsonObject } from '../../../util/json.js';
import type { WorkflowPort } from './port.js';

/** Fixed input identity plus a qualification callback around actual operations. */
export function invocationPort(source: WorkflowPort, signal: AbortSignal, qualify: () => void, revoke: (reason: string) => void): WorkflowPort {
  const requestId = source.requestId;
  const deadline = source.deadline();
  const live = (): void => {
    qualify();
    if (source.requestId !== requestId) throw new ServiceError('invalid-workflow-call');
    source.qualify();
  };
  const settled = (): boolean => signal.aborted || source.requestId !== requestId || source.settled();
  return {
    requestId, signal, channel: source.channel, delegation: source.delegation,
    protocol: source.protocol, get tools() { return source.tools; }, journalPath: source.journalPath,
    get records() { return source.records; },
    qualify: live,
    stopWait: () => source.stopWait(),
    deadline: () => deadline,
    settled,
    record: () => source.record(),
    // A selection is a read-only fact of the admitted input; the view passes
    // it through without extending the invocation's own eligibility.
    selection: () => source.selection(),
    readContext: key => { live(); const history = source.readContext(key); live(); return { ...history, recheck: () => { live(); history.recheck(); live(); } }; },
    appendContext: changes => { if (settled()) return false; live(); return source.appendContext(changes); },
    append: changes => { live(); source.append(changes); },
    // A size preview must not requalify or write. It only asks the source.
    recoveryBytes: pending => source.recoveryBytes(pending),
    cleanupTool: (batch, carrier) => {
      if (!isJsonObject(batch.declaration.value) || batch.declaration.value.requestId !== requestId) throw new ServiceError('invalid-workflow-call');
      source.cleanupTool(batch, carrier);
    },
    binding: name => { live(); return source.binding(name); },
    carrier: key => { live(); return source.carrier(key); },
    // These mirror a successful synchronous append; never requalify midway.
    registerInvestigation: carrier => source.registerInvestigation(carrier),
    dropInvestigation: key => source.dropInvestigation(key),
    newTurnId: () => { live(); return source.newTurnId(); },
    call: ref => { live(); return source.call(ref); },
    readInvestigation: entry => { live(); source.readInvestigation(entry); live(); },
    check: (action, model) => { live(); source.check(action, model); live(); },
    checkTool: (action, tool, extraSources) => { live(); source.checkTool(action, tool, extraSources); live(); },
    toolDecision: (action, tool, sources) => { live(); const decision = source.toolDecision(action, tool, sources); live(); return decision; },
    sourceDecision: sources => { live(); const decision = source.sourceDecision(sources); live(); return decision; },
    skillCatalog: () => source.skillCatalog(),
    secretFor: provider => { live(); const secret = source.secretFor(provider); live(); return secret; },
    authorizeSources: request => { live(); source.authorizeSources(request); live(); },
    recall: execution => { live(); return source.recall(execution); },
    outbound: request => source.outbound(request),
    persistRequest: (ref, record) => { live(); return source.persistRequest(ref, record); },
    admitTools: calls => { live(); return source.admitTools(calls); },
    toolCeiling: () => { live(); return source.toolCeiling(); },
    failTree: code => { live(); revoke(code); source.failTree(code); },
    trackTool: ref => source.trackTool(ref),
    attemptObservation: (ref, number) => source.attemptObservation?.(ref, number),
    recordAttempt: (ref, attempt) => {
      if (!settled()) { live(); return source.recordAttempt(ref, attempt); }
      // Only the abandoned original pending attempt may close after revocation.
      const current = source.records.get(attemptKey(ref, attempt.number));
      if (source.requestId !== requestId || attempt.status !== 'failed' || typeof current !== 'object' || current === null || !('status' in current) || current.status !== 'pending') return false;
      return source.recordCleanupAttempt(requestId, ref, attempt);
    },
    recordCleanupAttempt: (id, ref, attempt) => id === requestId && source.recordCleanupAttempt(id, ref, attempt),
    recordSummaryAttempt: (ref, attempt) => {
      if (!settled()) { live(); return source.recordSummaryAttempt(ref, attempt); }
      return attempt.status === 'failed' ? source.recordCleanupAttempt(requestId, ref, attempt) : false;
    },
    commitSample: (ref, attempt, record) => { live(); source.commitSample(ref, attempt, record); },
    save: (revise, phase) => { live(); source.save(revise, () => { phase(); live(); }); },
    complete: (output, phase) => { live(); source.complete(output, () => { phase(); live(); }); },
    fail: (code, details) => { live(); revoke(code); source.fail(code, details); },
    block: code => { live(); revoke(code); source.block(code); },
  };
}
