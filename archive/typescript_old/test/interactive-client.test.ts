import test from 'node:test';
import assert from 'node:assert/strict';
import { defineInteractiveChannel } from '../src/index.js';
import type { ProviderProtocol, InputView, PartialMessage, PublicMessage, WatchEvent } from '../src/types.js';
import { setup, provider, deferred } from './workflow-fixture.js';

function interactive() {
  return defineInteractiveChannel({
    name: 'investigation', version: '1',
    conversation: { model: (provider.id + '/' + 'text'), instructions: 'Answer from the supplied evidence.', sampling: { maxOutputTokens: 128 } },
    limits: { timeoutMs: 20_000, maxModelCalls: 4, maxQueuedInputs: 4 },
  });
}

function makeProjection() {
  type State = { input?: InputView; partial: PartialMessage | null; lastSequence: number; messages: Map<string, PublicMessage> };
  const states = new Map<string, State>();
  const seenDeltas = new Set<string>();
  let selected: string | undefined;
  let account = '';
  let accountGeneration = 0;
  let connectionGeneration = 0;
  const stateFor = (requestId: string) => {
    let state = states.get(requestId);
    if (!state) { state = { partial: null, lastSequence: 0, messages: new Map() }; states.set(requestId, state); }
    return state;
  };
  const messageKey = (message: PublicMessage) => message.messageId;
  const apply = (event: WatchEvent) => {
    const state = stateFor(event.input.requestId);
    if (!state.input || event.input.commitSeq >= state.input.commitSeq) state.input = event.input;
    if (event.type === 'snapshot' && Object.hasOwn(event, 'partial')) {
      state.partial = event.partial ?? null;
      state.lastSequence = 0;
    }
    if (event.type === 'message' && event.message) state.messages.set(messageKey(event.message), event.message);
    if (event.type === 'delta' && event.delta) {
      const delta = event.delta;
      const identity = [delta.turnId, delta.requestRef, delta.attempt, delta.messageId].join(':');
      const dedup = `${identity}:${delta.sequence}`;
      if (seenDeltas.has(dedup)) return;
      seenDeltas.add(dedup);
      if (state.partial && [state.partial.turnId, state.partial.requestRef, state.partial.attempt, state.partial.messageId].join(':') !== identity) {
        state.partial = null;
        state.lastSequence = 0;
      }
      if (delta.sequence <= state.lastSequence) return;
      state.partial = { turnId: delta.turnId, requestRef: delta.requestRef, attempt: delta.attempt, messageId: delta.messageId,
        text: (state.partial?.text ?? '') + delta.text };
      state.lastSequence = delta.sequence;
    }
  };
  const changeAccount = (next: string) => {
    account = next;
    accountGeneration++;
    connectionGeneration = 0;
    selected = undefined;
    states.clear();
    seenDeltas.clear();
  };
  const reconnect = () => { connectionGeneration++; };
  const capture = () => {
    const capturedAccount = account, capturedAccountGeneration = accountGeneration, capturedConnection = connectionGeneration;
    return (event: WatchEvent) => {
      if (account !== capturedAccount || accountGeneration !== capturedAccountGeneration || connectionGeneration !== capturedConnection) return;
      apply(event);
    };
  };
  return {
    apply,
    changeAccount,
    reconnect,
    capture,
    select(requestId: string) { selected = requestId; },
    visiblePartial() { return selected ? stateFor(selected).partial : null; },
    messages(requestId: string) { return [...stateFor(requestId).messages.values()].sort((a, b) => a.position.commitSeq - b.position.commitSeq || a.position.index - b.position.index); },
    input(requestId: string) { return stateFor(requestId).input; },
  };
}

function inputView(requestId: string, turnId: string): InputView {
  return { sessionId: 'session', requestId, commitSeq: 1, contentVersion: '1', status: 'working', cancelRequested: false,
    progress: { phase: 'conversation' }, delivery: 'included', turnId };
}

test('switching the selected input keeps partials scoped and ignores callbacks from an old account or connection', () => {
  const client = makeProjection();
  client.changeAccount('alice');
  const oldConnection = client.capture();
  const q1 = inputView('q1', 'turn-1'), q2 = inputView('q2', 'turn-2');
  const first = { turnId: 'turn-1', requestRef: 'request-1', attempt: 1, messageId: 'message-1', text: 'first', kind:'text' as const, blockIndex:0, sequence: 1 };
  oldConnection({ type: 'delta', input: q1, delta: first });
  client.select('q1');
  assert.equal(client.visiblePartial()?.text, 'first');

  client.apply({ type: 'snapshot', input: q2, partial: null });
  client.select('q2');
  assert.equal(client.visiblePartial(), null);
  oldConnection({ type: 'delta', input: q1, delta: { ...first, text: 'stale', sequence: 2 } });
  assert.equal(client.visiblePartial(), null);

  client.reconnect();
  const priorConnection = client.capture();
  client.reconnect();
  priorConnection({ type: 'snapshot', input: q2, partial: null });
  assert.equal(client.input('q2'), q2);
  client.changeAccount('bob');
  assert.equal(client.visiblePartial(), null);
  assert.equal(client.input('q1'), undefined);
  const priorAccount = client.capture();
  client.changeAccount('alice');
  priorAccount({ type: 'snapshot', input: q2, partial: { turnId: 'turn-2', requestRef: 'r', attempt: 1, messageId: 'm', text: 'wrong account' } });
  assert.equal(client.visiblePartial(), null);
  assert.equal(client.input('q2'), undefined);
});

test('deduplicates deltas by turn, request, attempt, message, and sequence; a null snapshot clears the partial', () => {
  const client = makeProjection();
  const input = inputView('q1', 'turn-1');
  client.apply({ type: 'snapshot', input, partial: null });
  client.select('q1');
  const delta = { turnId: 'turn-1', requestRef: 'request-1', attempt: 1, messageId: 'message-1', text: 'A', kind:'text' as const, blockIndex:0, sequence: 1 };
  client.apply({ type: 'delta', input, delta });
  client.apply({ type: 'delta', input, delta });
  client.apply({ type: 'delta', input, delta: { ...delta, text: 'B', sequence: 2 } });
  assert.equal(client.visiblePartial()?.text, 'AB');
  client.apply({ type: 'snapshot', input, partial: null });
  assert.equal(client.visiblePartial(), null);
});

test('reconnect applies snapshot before fixed-boundary history and merges an unseen older message by id and position', async t => {
  const p: ProviderProtocol = { async *stream() { yield { type: 'result', text: 'verified result', stop: 'stop' }; } };
  const f = await setup(t, { channels: [interactive()], protocol: p });
  const session = await f.create();
  const submission = await session.submit({branchId:'main', requestId: 'q1', content: 'investigate this' });
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'verified result' });

  const client = makeProjection();
  client.changeAccount('alice');
  const callback = client.capture();
  const watch = session.watch({ requestId: 'q1' });
  const snapshot = await watch.next();
  assert.equal(snapshot.value?.type, 'snapshot');
  callback(snapshot.value!);
  const untilCommit = (await session.view()).commitSeq;
  const page = await session.messages({ untilCommit, limit: 1 });
  assert.equal(page.untilCommit, untilCommit);
  assert.ok(page.items.length);
  // The newer snapshot contains current input state but no conversation messages.
  assert.equal(client.messages('q1').length, 0);
  for (const message of page.items) callback({ type: 'message', input: { ...snapshot.value!.input, commitSeq: message.position.commitSeq }, message });
  const secondPage = page.cursor ? await session.messages({ untilCommit, limit: 1, cursor: page.cursor }) : undefined;
  for (const message of secondPage?.items ?? []) callback({ type: 'message', input: { ...snapshot.value!.input, commitSeq: message.position.commitSeq }, message });
  for (const message of [...page.items, ...(secondPage?.items ?? [])]) callback({ type: 'message', input: { ...snapshot.value!.input, commitSeq: message.position.commitSeq }, message });

  const messages = client.messages('q1');
  assert.deepEqual(messages.map(message => [message.role, message.content]), [['user', 'investigate this'], ['assistant', 'verified result']]);
  assert.equal(messages.length, 2);
  assert.equal(client.input('q1')?.commitSeq, snapshot.value!.input.commitSeq);
  await watch.return(undefined);
});

test('observation disconnect and queue overflow leave the turn running; reconnect can backfill completed history', async t => {
  const started = deferred(), startFlood = deferred(), floodComplete = deferred(), release = deferred();
  const p: ProviderProtocol = { async *stream() {
    started.resolve();
    await startFlood.promise;
    for (let i = 0; i < 40; i++) yield { type: 'delta', text: `part-${i};` };
    floodComplete.resolve();
    await release.promise;
    yield { type: 'result', text: 'all parts committed', stop: 'stop' };
  } };
  const f = await setup(t, { channels: [interactive()], protocol: p });
  const session = await f.create();
  const submission = await session.submit({branchId:'main', requestId: 'q1', content: 'produce a result' });
  await started.promise;

  const controller = new AbortController();
  const observer = session.watch({ requestId: 'q1', signal: controller.signal });
  assert.equal((await observer.next()).value?.type, 'snapshot');
  controller.abort();
  await assert.rejects(observer.next());
  await observer.return(undefined).catch(() => {});
  assert.equal((await session.findInput('q1'))?.status, 'working');

  const slow = session.watch({ requestId: 'q1' });
  assert.equal((await slow.next()).value?.type, 'snapshot');
  startFlood.resolve();
  await floodComplete.promise;
  await assert.rejects(slow.next(), error => String(error).includes('slow-observer'));
  release.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'all parts committed' });

  const client = makeProjection();
  client.changeAccount('alice');
  const callback = client.capture();
  const reconnect = session.watch({ requestId: 'q1' });
  const first = await reconnect.next();
  assert.equal(first.value?.type, 'snapshot');
  callback(first.value!);
  const untilCommit = (await session.view()).commitSeq;
  const history = await session.messages({ untilCommit });
  for (const message of history.items) callback({ type: 'message', input: first.value!.input, message });
  assert.equal(client.messages('q1').at(-1)?.content, 'all parts committed');
  await reconnect.return(undefined);
});

test('reconnecting to a queued follow-up backfills the prior answer into its selected history exactly once', async t => {
  const q1Started = deferred(), q2Started = deferred(), releaseQ1 = deferred(), releaseQ2 = deferred();
  const p: ProviderProtocol = { async *stream(request) {
    const lastUser = request.payload.messages.filter(message => message.role === 'user').at(-1)?.content ?? '';
    if (lastUser === 'question one') {
      q1Started.resolve();
      await releaseQ1.promise;
      yield { type: 'result', text: 'answer one', stop: 'stop' };
    } else {
      q2Started.resolve();
      await releaseQ2.promise;
      yield { type: 'result', text: 'answer two', stop: 'stop' };
    }
  } };
  const f = await setup(t, { channels: [interactive()], protocol: p });
  const session = await f.create();
  const q1 = await session.submit({branchId:'main', requestId: 'q1', content: 'question one' });
  await q1Started.promise;
  await session.submit({branchId:'main', requestId: 'q2', content: 'question two', mode: 'followUp' });

  const oldObservation = session.watch({ requestId: 'q2' });
  const queued = await oldObservation.next();
  assert.equal(queued.value?.type, 'snapshot');
  assert.equal(queued.value?.input.delivery, 'queued');

  releaseQ1.resolve();
  let included: WatchEvent | undefined;
  while (!included) {
    const next = await oldObservation.next();
    assert.equal(next.done, false);
    if (next.value?.type === 'snapshot' && next.value.input.delivery === 'included') included = next.value;
  }
  await q2Started.promise;
  await oldObservation.return(undefined);

  const client = makeProjection();
  client.changeAccount('alice');
  client.select('q2');
  const reconnect = session.watch({ requestId: 'q2' });
  const snapshot = await reconnect.next();
  assert.equal(snapshot.value?.type, 'snapshot');
  assert.equal(snapshot.value?.input.delivery, 'included');
  const untilCommit = snapshot.value!.input.commitSeq;
  let page = await session.messages({ untilCommit, limit: 2 });
  const recovered: PublicMessage[] = [];
  while (true) {
    for (const message of page.items) {
      recovered.push(message);
      client.apply({ type: 'message', input: snapshot.value!.input, message });
    }
    if (!page.cursor) break;
    page = await session.messages({ untilCommit, limit: 2, cursor: page.cursor });
  }
  const previousAnswer = recovered.find(message => message.role === 'assistant' && message.content === 'answer one');
  assert.ok(previousAnswer);
  client.apply({ type: 'message', input: snapshot.value!.input, message: previousAnswer });
  assert.equal(client.messages('q2').filter(message => message.content === 'answer one').length, 1);
  assert.deepEqual(client.messages('q2').map(message => [message.role, message.content]), [
    ['user', 'question one'], ['assistant', 'answer one'], ['user', 'question two'],
  ]);

  releaseQ2.resolve();
  let result: WatchEvent | undefined;
  while (!result) {
    const next = await reconnect.next();
    assert.equal(next.done, false);
    client.apply(next.value!);
    if (next.value?.type === 'result') result = next.value;
  }
  assert.equal(result.input.status, 'completed');
  await reconnect.return(undefined);

  const finalPage = await session.messages({ untilCommit: (await session.view()).commitSeq });
  assert.equal(finalPage.items.length, 4);
  assert.equal(finalPage.items.filter(message => message.content === 'answer one').length, 1);
  assert.deepEqual(finalPage.items.map(message => [message.role, message.content]), [
    ['user', 'question one'], ['assistant', 'answer one'], ['user', 'question two'], ['assistant', 'answer two'],
  ]);
  assert.deepEqual(client.messages('q2').map(message => [message.role, message.content]), finalPage.items.map(message => [message.role, message.content]));
});
