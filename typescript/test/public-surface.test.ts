/** The handles a host may name: the operations each one carries, and what it does not.

    Two layers are pinned here. The type layer is what actually hides the
    engine: `SessionHandle`, `SubmissionHandle`, `WorkflowContext` and
    `AgentServerHandle` are the declared results of `createAgentServer`,
    `createSession`, `openSession` and `submit`, so a host cannot name the
    journal, the input/submission registries or the commit paths the execution
    layers drive. The runtime layer shows what the same handles are: the
    implementation objects themselves, because TypeScript erases the narrowed
    type. Both statements are needed — the first says a host cannot call these
    members, the second says exactly where the boundary lives. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { createAgentServer, defineWorkflowChannel } from '../src/index.js';
import type { AgentServerHandle, SessionHandle, SubmissionHandle, WorkflowContext } from '../src/index.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

/** The host-facing operations must all exist; a missing one fails this alias. */
type Retained = Pick<SessionHandle,
  | 'sessionId' | 'submit' | 'continueWorkflow' | 'cancel' | 'interruptAndSend' | 'whenIdle' | 'recover' | 'close'
  | 'view' | 'usage' | 'context' | 'response' | 'findInput' | 'listInputs' | 'toolFacts' | 'readToolValue'
  | 'activity' | 'watch' | 'messages' | 'safePoints' | 'rewind' | 'configuration' | 'configure'>;
type RetainedSubmission = Pick<SubmissionHandle, 'requestId' | 'wait'>;
type RetainedContext = Pick<WorkflowContext, 'request' | 'investigate' | 'save' | 'finish' | 'toolFacts' | 'readToolValue'>;
type RetainedServer = Pick<AgentServerHandle,
  'createSession' | 'openSession' | 'listSessions' | 'deleteSession' | 'rebindSession' | 'recover' | 'refreshMcpTools' | 'close'>;

/** Every alias below must fail to compile; an unused directive fails the build instead. */

// @ts-expect-error a commit path belongs to the session, not to the host that drives it
type HiddenAppendBusiness = SessionHandle['appendBusiness'];
// @ts-expect-error the batch commit path stays internal
type HiddenCommitChanges = SessionHandle['commitChanges'];
// @ts-expect-error a terminal is written by the session's own settlement, never by the host
type HiddenFailInput = SessionHandle['failInput'];
// @ts-expect-error the workflow revision is committed by the workflow layer
type HiddenCommitWorkflow = SessionHandle['commitWorkflow'];
// @ts-expect-error the journal is the session's storage handle
type HiddenJournal = SessionHandle['journal'];
// @ts-expect-error the admitted-input registry is the session's own state
type HiddenInputs = SessionHandle['inputs'];
// @ts-expect-error the submission registry is the session's own state
type HiddenSubmissions = SessionHandle['submissions'];
// @ts-expect-error the projection under an already-made read decision is server-side
type HiddenViewProjection = SessionHandle['viewProjection'];
// @ts-expect-error the kind-specific execution state is not a host fact
type HiddenInteractive = SessionHandle['interactive'];
// @ts-expect-error the binding rebind is reached through `AgentServerHandle.rebindSession`
type HiddenRebind = SessionHandle['rebind'];

// @ts-expect-error publishing a terminal is the session's job
type HiddenSubmissionFinish = SubmissionHandle['finish'];
// @ts-expect-error cancellation has one meaning: `SessionHandle.cancel`
type HiddenSubmissionCancel = SubmissionHandle['cancel'];
// @ts-expect-error reopening a blocked wait belongs to the resume path
type HiddenSubmissionReopen = SubmissionHandle['reopen'];

// @ts-expect-error the invocation's own signal is not a business operation
type HiddenContextSignal = WorkflowContext['signal'];
// @ts-expect-error the bounded drain belongs to the driver in run.ts
type HiddenContextDrain = WorkflowContext['drain'];
// @ts-expect-error the driver closes the handle after advance returns
type HiddenContextClose = WorkflowContext['close'];
// @ts-expect-error the changed marker decides whether another phase may start
type HiddenContextChanged = WorkflowContext['changed'];
// @ts-expect-error the review named this one; the handle never had it, and must not gain it
type HiddenContextRevoke = WorkflowContext['revoke'];

// @ts-expect-error the live registry of sessions is the server's own state
type HiddenSessions = AgentServerHandle['sessions'];
// @ts-expect-error the volume lock is the server's own resource
type HiddenLock = AgentServerHandle['lock'];

/** One workflow channel whose advance hands the context to the test. */
function channelOf(sink: { context?: WorkflowContext }) {
  return defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => JSON.parse(content) as unknown,
    advance: (_progress, context) => {
      sink.context = context;
      context.finish({ done: true });
    },
  });
}

test('the declared handles carry the host operations and not the engine members', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-public-surface-'));
  const sink: { context?: WorkflowContext } = {};
  const channel = channelOf(sink);
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol({ text: 'unused' }),
  });
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });

  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', '{"question":"go"}');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { done: true } });

  // The operations a host may call exist on every handle.
  for (const name of ['view', 'submit', 'cancel', 'recover', 'close', 'listInputs', 'findInput', 'usage', 'watch'] as const) {
    assert.equal(typeof session[name], 'function', `session.${name}`);
  }
  assert.equal(typeof submission.wait, 'function');
  assert.equal(typeof submission.requestId, 'string');
  assert.ok(sink.context !== undefined);
  for (const name of ['request', 'investigate', 'save', 'finish', 'toolFacts', 'readToolValue'] as const) {
    assert.equal(typeof sink.context[name], 'function', `context.${name}`);
  }

  // A handle is the implementation object: the narrowing above is a type-level
  // contract, and erasure leaves the engine members reachable at runtime. The
  // public entry is not exported as those classes, so this is not a host path —
  // only a deep import can name them.
  assert.equal('appendBusiness' in session, true, 'the session instance keeps its commit path');
  assert.equal('journal' in session, true, 'the session instance owns its journal');
  assert.equal('changed' in sink.context, true, 'the invocation keeps its changed marker');
  assert.equal('revoke' in sink.context, false, 'no handle ever had a revoke');
  assert.equal('sessions' in server, true, 'the handle is the class instance, so its private registry is a real property');

  // The package entry names no implementation class: `WorkflowContext` is a
  // type, and the other three were never terminal exports.
  const entry = await import('../src/index.js');
  assert.equal('WorkflowContext' in entry, false, 'the context class value is not a public export');
  assert.equal('Session' in entry, false);
  assert.equal('Submission' in entry, false);
  assert.equal('AgentServer' in entry, false);

  // `Submission.cancel` is gone from the object, not just from the type: the
  // only remaining abort is the internal one the session calls after it saved
  // the stop decision, so a host cannot produce a second cancellation meaning.
  assert.equal('cancel' in submission, false);
  assert.equal('abort' in submission, true);
  assert.equal('finish' in submission, true);
});
