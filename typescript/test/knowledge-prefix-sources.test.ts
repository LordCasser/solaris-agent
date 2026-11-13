/** Knowledge count and revoked skill sources on a retained answer.

The historical prefix is the persisted conversation projected once
(`buildInteractiveMessages`). Selected skill bodies are not part of that
prefix: `skillOutbound` appends them only to the protocol copy, after the
frozen messages, and a later selection does not rewrite an earlier request.

A retained answer keeps the `skill:<id>` sources frozen with it.
`authorizeSavedSkills` reads those sources, not the session's current
knowledge. Dropping the skill from the current selection does not drop them
from a later `response` read.
*/
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { createAgentServer, defineInteractiveChannel, ServiceError } from '../src/index.js';
import type { ConfigurationDeclaration } from '../src/definitions/configuration.js';
import type { ModelMessage } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const BODY_A = 'SKILLBODY_PREFIX_A';
const BODY_B = 'SKILLBODY_PREFIX_B';
const BODY_C = 'SKILLBODY_PREFIX_C';
const OLD_SKILL = 'skill:a/review';
const NEW_SKILL = 'skill:b/review';

function writeSkill(root: string, relative: string, text: string): void {
  const directory = join(root, ...relative.split('/'));
  mkdirSync(directory, { recursive: true });
  writeFileSync(join(directory, 'SKILL.md'), text, 'utf8');
}

function channel(root: string): ReturnType<typeof defineInteractiveChannel> {
  const knowledge: ConfigurationDeclaration['knowledge'] = {
    directory: root,
    ids: ['a/review', 'b/review', 'c/review'],
  };
  return defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Chat briefly.',
    sampling: { maxOutputTokens: 32 },
    configuration: { knowledge },
  });
}

function serviceError(error: unknown, code: string, status: number): boolean {
  return error instanceof ServiceError && error.code === code && error.status === status;
}

/** Persisted-history projection: skill bodies are a trailing protocol suffix. */
function historyOf(messages: readonly ModelMessage[]): ModelMessage[] {
  let end = messages.length;
  while (end > 0) {
    const message = messages[end - 1];
    if (message === undefined || message.role !== 'system' || !message.content.startsWith('skill:')) break;
    end -= 1;
  }
  return messages.slice(0, end);
}

/** Leading system messages. The initialization prefix is this run, once. */
function prefixLength(messages: readonly ModelMessage[]): number {
  let count = 0;
  for (const message of messages) {
    if (message.role !== 'system') break;
    count += 1;
  }
  return count;
}

type FrozenAnswer = { messages: ModelMessage[] };

function frozenAnswers(session: Session): FrozenAnswer[] {
  const found: FrozenAnswer[] = [];
  for (const value of session.journal.records.values()) {
    if (typeof value === 'object' && value !== null && 'purpose' in value && value.purpose === 'answer' && 'messages' in value && Array.isArray(value.messages)) {
      found.push(value as FrozenAnswer);
    }
  }
  return found;
}

function workspace(actions: Access[], authorize: Authorize): { server: AgentServer; protocol: FakeProtocol; skills: string; temp: string } {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-knowledge-prefix-'));
  const skills = join(temp, 'skills');
  mkdirSync(skills);
  writeSkill(skills, 'a/review', BODY_A);
  writeSkill(skills, 'b/review', BODY_B);
  writeSkill(skills, 'c/review', BODY_C);
  const protocol = new FakeProtocol({ text: 'ok' });
  const server = createAgentServer({
    dataDir: join(temp, 'data'),
    channels: [channel(skills)],
    providers: [PROVIDER],
    authorize: access => {
      actions.push(access);
      return authorize(access);
    },
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  return { server, protocol, skills, temp };
}

test('knowledge count does not change the historical prefix', async t => {
  const actions: Access[] = [];
  const { server, protocol, temp } = workspace(actions, () => true);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const branchId = session.configuration().branchId!;
  assert.deepEqual(session.configuration().values.knowledge, []);

  assert.deepEqual(await (await session.submit('none', 'first')).wait(), { status: 'completed', output: 'ok' });
  const firstFrozen = structuredClone(frozenAnswers(session)[0]!.messages);
  const firstPayload = protocol.requests[0]!.payload.messages;
  const firstPrefix = prefixLength(firstPayload);
  assert.equal(historyOf(firstPayload).length, firstFrozen.length);
  assert.deepEqual(historyOf(firstPayload), firstFrozen);
  assert.equal(firstPayload.length, firstFrozen.length);

  session.configure({ knowledge: ['a/review'] }, { branchId });
  assert.deepEqual(await (await session.submit('one', 'second')).wait(), { status: 'completed', output: 'ok' });
  const secondPayload = protocol.requests[1]!.payload.messages;
  const secondHistory = historyOf(secondPayload);
  assert.equal(prefixLength(secondPayload), firstPrefix);
  assert.deepEqual(secondHistory.slice(0, firstFrozen.length), firstFrozen);
  assert.equal(secondHistory.length, firstFrozen.length + 2);
  assert.equal(secondPayload.length, secondHistory.length + 1);
  assert.deepEqual(secondHistory, frozenAnswers(session)[1]!.messages);
  assert.deepEqual(frozenAnswers(session)[0]!.messages, firstFrozen);
  assert.equal(JSON.stringify(frozenAnswers(session)[0]!.messages).includes(BODY_A), false);
  assert.equal(String(secondPayload.at(-1)!.content).includes(BODY_A), true);
  assert.equal(String(secondPayload[0]!.content).includes(BODY_A), false);

  const secondFrozen = structuredClone(frozenAnswers(session)[1]!.messages);
  session.configure({ knowledge: ['a/review', 'b/review', 'c/review'] }, { branchId });
  assert.deepEqual(await (await session.submit('three', 'third')).wait(), { status: 'completed', output: 'ok' });
  const thirdPayload = protocol.requests[2]!.payload.messages;
  const thirdHistory = historyOf(thirdPayload);
  assert.equal(prefixLength(thirdPayload), firstPrefix);
  assert.deepEqual(thirdHistory.slice(0, secondFrozen.length), secondFrozen);
  assert.equal(thirdHistory.length, secondFrozen.length + 2);
  assert.equal(thirdPayload.length, thirdHistory.length + 3);
  assert.deepEqual(thirdHistory, frozenAnswers(session)[2]!.messages);
  assert.deepEqual(frozenAnswers(session)[0]!.messages, firstFrozen);
  assert.deepEqual(frozenAnswers(session)[1]!.messages, secondFrozen);
  const frozenText = JSON.stringify([frozenAnswers(session)[0]!.messages, frozenAnswers(session)[1]!.messages]);
  assert.equal(frozenText.includes(BODY_A) || frozenText.includes(BODY_B) || frozenText.includes(BODY_C), false);
  const suffix = thirdPayload.slice(thirdHistory.length).map(message => message.content);
  assert.deepEqual(suffix.map(content => content.startsWith('skill:')), [true, true, true]);
  assert.equal(suffix.some(content => content.includes(BODY_A) && content.includes(BODY_B) && content.includes(BODY_C)), false);
  assert.equal(suffix.filter(content => content.includes(BODY_A) || content.includes(BODY_B) || content.includes(BODY_C)).length, 3);
});

test('a retained response keeps its revoked skill source', async t => {
  const actions: Access[] = [];
  let revoke = false;
  const { server, temp } = workspace(actions, access => {
    if (revoke && access.action === 'read' && (access.sources ?? []).includes(OLD_SKILL)) return false;
    return true;
  });
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const branchId = session.configuration().branchId!;
  session.configure({ knowledge: ['a/review'] }, { branchId });
  assert.deepEqual(await (await session.submit('kept', 'question')).wait(), { status: 'completed', output: 'ok' });
  const ref = session.activity().requests.find(request => request.purpose === 'answer')?.requestRef;
  assert.equal(typeof ref, 'string');
  session.configure({ knowledge: ['b/review'] }, { branchId });
  assert.deepEqual(session.configuration().values.knowledge, ['b/review']);

  revoke = true;
  actions.length = 0;
  let view: unknown;
  let error: unknown;
  try {
    view = session.response(ref!);
  } catch (caught) {
    error = caught;
  }
  const material = actions.filter(access => access.action === 'read' && (access.sources?.length ?? 0) > 0).map(access => access.sources);
  assert.ok(material.some(sources => sources?.includes(OLD_SKILL)), `sources ${JSON.stringify(material)}`);
  assert.equal(material.every(sources => sources?.length === 1 && sources[0] === NEW_SKILL), false);
  assert.equal(view, undefined);
  assert.equal(serviceError(error, 'forbidden', 403), true);
});
