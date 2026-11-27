/** Background declarations join the existing identity freezes.

    A tool's declared background policy is part of its definition fingerprint,
    so a deferred admission that searched under one policy reports the tool as
    changed instead of reusing that authorization under another. An interactive
    channel's declared policy is part of its implementation hash, so a session
    bound under one policy is incompatible with a deployment of another until
    an explicit rebind accepts it; once the experiment is enabled, the policies
    of the channel's available opted-in tools enter that hash too, so a direct
    tool's changed lifetime or detach eligibility is another deployment for a
    frozen request that named it. The legacy values below were captured from
    the same declarations before the fields existed: a declaration that omits
    the policy keeps them, in every channel kind. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import { definitionFingerprint } from '../src/core/tool/discovery.js';
import type { BackgroundDeclaration, InteractiveChannel } from '../src/definitions/interactiveChannel.js';
import type { ToolBackground, ToolDefinition } from '../src/definitions/tool.js';
import type { WorkflowBinding, WorkflowChannel } from '../src/definitions/workflowChannel.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { implementationDescriptor, implementationHash } from '../src/server/implementation.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

// The descriptor hash of `chat()` before `background` existed.
const LEGACY_INTERACTIVE_HASH = 'e05bc90d7e53554ca00f3c08ed238c79176d5cfe8bedf6a961937bc73b2498be';
// The descriptor hash of `FLOW` (two configurations, one delegation target) before `background` existed.
const LEGACY_WORKFLOW_HASH = '077fc7286adc7f5efe4153fb8bacdc5186e0a0c394db500713c2b81be2a3f2ef';
// The fingerprint of `alpha()` before `background` existed.
const LEGACY_TOOL_FINGERPRINT = '3d58fdb0b240df2068d8ca216a06b0a31e00bcaafadc352237980ac81657ae72';

const HELPER = { model: 'prov/text', instructions: 'Help.', end: { type: 'object' } };
const SCHEMA = { type: 'object', properties: {} };

function chat(background?: BackgroundDeclaration): InteractiveChannel {
  return defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['beta', 'alpha'], deferredTools: ['beta'],
    delegation: { maxGeneration: 2, maxChildren: 2, targets: { helper: HELPER } },
    ...(background === undefined ? {} : { background }),
  });
}

function alpha(background?: ToolBackground): ToolDefinition {
  return defineTool({
    name: 'alpha', description: 'Alpha orders.', parameters: SCHEMA, sources: ['src:a'], replay: 'safe', execute: () => 'alpha',
    ...(background === undefined ? {} : { background }),
  });
}

function beta(background?: ToolBackground): ToolDefinition {
  return defineTool({
    name: 'beta', description: 'Beta orders.', parameters: SCHEMA, execute: () => 'beta',
    ...(background === undefined ? {} : { background }),
  });
}

const FLOW: WorkflowChannel = defineWorkflowChannel({
  name: 'flow', version: '1',
  execute: { configurations: { main: { model: 'prov/text', instructions: 'Main.' }, pinned: { model: 'prov/text', instructions: 'Pinned.', tools: ['beta'], deferredTools: ['beta'] } } },
  initial: content => content, advance: () => {},
  delegation: { maxGeneration: 1, maxChildren: 1, targets: { helper: HELPER } },
});

/** One declared conversation resolved against the test catalog, its tool face left empty. */
function resolved(configuration: WorkflowBinding['configuration']): WorkflowBinding {
  return { configuration, provider: PROVIDER, model: PROVIDER.models[0], tools: [] };
}

/** One interactive channel's descriptor: its delegation target resolved, `optedIn` as the registry's selection. */
function interactiveDescriptor(channel: InteractiveChannel, optedIn?: readonly ToolDefinition[]): Record<string, unknown> {
  const targets = channel.delegation;
  const delegation = targets === undefined ? undefined : {
    maxGeneration: targets.maxGeneration, maxChildren: targets.maxChildren,
    targets: new Map(Object.entries(targets.targets).map(([name, configuration]) => [name, resolved(configuration)])),
  };
  return implementationDescriptor(channel, PROVIDER, PROVIDER.models[0], new Map(), delegation, undefined, optedIn);
}

/** One workflow channel's descriptor, every configuration and target resolved against the test catalog. */
function workflowDescriptor(channel: WorkflowChannel): Record<string, unknown> {
  const configurations = new Map(Object.entries(channel.execute.configurations).map(([name, configuration]) => [name, resolved(configuration)]));
  const targets = channel.delegation;
  const delegation = targets === undefined ? undefined : {
    maxGeneration: targets.maxGeneration, maxChildren: targets.maxChildren,
    targets: new Map(Object.entries(targets.targets).map(([name, configuration]) => [name, resolved(configuration)])),
  };
  return implementationDescriptor(channel, PROVIDER, PROVIDER.models[0], configurations, delegation);
}

function volume(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-background-identity-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

/** Assemble one server over the channel with the given registered tools; its declared names must be among them. */
function assemble(dataDir: string, channel: InteractiveChannel, registered: readonly ToolDefinition[] = [alpha(), beta()]): AgentServer {
  return createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: registered,
    authorize: () => true, resolveCredential: () => 'unused', protocol: new FakeProtocol(),
  }) as AgentServer;
}

function serviceError(error: unknown, code: string, status: number): boolean {
  return error instanceof ServiceError && error.code === code && error.status === status;
}

test('a tool without a background declaration keeps its legacy fingerprint; a declared policy is part of its identity', () => {
  assert.equal(definitionFingerprint(alpha()), LEGACY_TOOL_FINGERPRINT);
  // 相同设置稳定:两次独立声明得到同一指纹;显式 undefined 与省略是同一声明。
  assert.equal(definitionFingerprint(alpha({ maxLifetimeMs: 30_000 })), definitionFingerprint(alpha({ maxLifetimeMs: 30_000 })));
  const spelled: ToolDefinition = { ...alpha(), background: { maxLifetimeMs: 30_000, allowDetach: undefined } };
  assert.equal(definitionFingerprint(spelled), definitionFingerprint(alpha({ maxLifetimeMs: 30_000 })));
  // 变化后差异:启用本身与每个字段的变化都是另一份定义,也都不等于无声明。
  const variants = [
    alpha({}),
    alpha({ maxLifetimeMs: 30_000 }),
    alpha({ maxLifetimeMs: 60_000 }),
    alpha({ maxLifetimeMs: 30_000, foregroundTimeoutMs: 5_000 }),
    alpha({ maxLifetimeMs: 30_000, allowDetach: true }),
  ];
  const fingerprints = new Set([LEGACY_TOOL_FINGERPRINT, ...variants.map(definitionFingerprint)]);
  assert.equal(fingerprints.size, variants.length + 1);
});

test('a channel without a background declaration keeps its legacy hash, and no other kind ever carries one', () => {
  const descriptor = interactiveDescriptor(chat());
  assert.equal(implementationHash(descriptor), LEGACY_INTERACTIVE_HASH);
  assert.equal('background' in descriptor, false);
  // 策略只在通道层:main 与 delegation child 共用通道的配额,target 自身的描述符没有该键。
  assert.equal(JSON.stringify(descriptor).includes('"background"'), false);
  const flow = workflowDescriptor(FLOW);
  assert.equal(implementationHash(flow), LEGACY_WORKFLOW_HASH);
  assert.equal(JSON.stringify(flow).includes('"background"'), false);
  const generation = defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' });
  const loop = defineLoopChannel({ name: 'loop', version: '1', intervalMs: 60_000, execute: { configurations: { main: { model: 'prov/text', instructions: 'Main.' } } }, initial: content => content, advance: () => {} });
  for (const channel of [generation, loop]) {
    assert.equal('background' in implementationDescriptor(channel, PROVIDER, PROVIDER.models[0], new Map(), undefined), false);
  }
});

test('the same channel policy is one hash and every other policy is another deployment', () => {
  const declared = (background: BackgroundDeclaration): string => implementationHash(interactiveDescriptor(chat(background)));
  const variants: [string, BackgroundDeclaration][] = [
    ['enabled with defaults', {}],
    ['quota 4', { maxTasks: 4 }],
    ['quota 8', { maxTasks: 8 }],
    ['detach', { allowDetach: true }],
    ['quota 4 with detach', { maxTasks: 4, allowDetach: true }],
  ];
  const seen = new Map<string, string>([['no declaration', LEGACY_INTERACTIVE_HASH]]);
  for (const [name, background] of variants) {
    const hash = declared(background);
    assert.equal(hash, declared(background), name);
    assert.equal(seen.has(hash), false, `${name} shares a deployment with ${seen.get(hash)}`);
    seen.set(hash, name);
  }
  // 描述符只写已声明的字段:显式 undefined 与省略等价,全默认写成空对象而不是消失。
  const spelled = interactiveDescriptor({ ...chat(), background: { maxTasks: 4, allowDetach: undefined } });
  assert.deepEqual(spelled.background, { maxTasks: 4 });
  assert.equal(implementationHash(spelled), declared({ maxTasks: 4 }));
  assert.deepEqual(interactiveDescriptor(chat({})).background, {});
});

test('an assembled server binds the declared policy into availableHash; another policy needs an explicit rebind', async t => {
  const dataDir = volume(t);
  const target = { channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL };
  // 无配置的部署:装配后的绑定哈希与引入 background 之前完全相同。
  const legacy = assemble(dataDir, chat());
  let branch: unknown;
  try {
    const created = legacy.createSession(target);
    branch = created.view().branch;
    assert.equal(created.view().implementation?.boundHash, LEGACY_INTERACTIVE_HASH);
  } finally {
    await legacy.close();
  }
  // 策略变化后的再部署:旧会话不兼容,不会静默采用新策略;新会话生来绑定新策略。
  const first = assemble(dataDir, chat({ maxTasks: 4 }));
  let policyHash: string | undefined;
  try {
    const session = first.openSession(target);
    policyHash = session.view().implementation?.availableHash;
    assert.notEqual(policyHash, LEGACY_INTERACTIVE_HASH);
    assert.equal(session.view().implementation?.compatible, false);
    assert.equal(first.createSession({ ...target, sessionId: randomUUID() }).view().implementation?.compatible, true);
  } finally {
    await first.close();
  }
  // 相同策略的再部署给出同一哈希。
  const same = assemble(dataDir, chat({ maxTasks: 4 }));
  try {
    assert.equal(same.openSession(target).view().implementation?.availableHash, policyHash);
  } finally {
    await same.close();
  }
  // 又一策略:rebind 必须点名当前部署的哈希,点名上一策略被拒;接受后才兼容。
  const other = assemble(dataDir, chat({ maxTasks: 4, allowDetach: true }));
  try {
    const before = other.openSession(target).view().implementation!;
    assert.notEqual(before.availableHash, policyHash);
    assert.equal(before.compatible, false);
    assert.throws(
      () => other.rebindSession({ ...target, expectedHead: branch, implementationHash: policyHash }),
      error => serviceError(error, 'implementation-mismatch', 409),
    );
    const accepted = other.rebindSession({ ...target, expectedHead: branch, implementationHash: before.availableHash });
    assert.equal(accepted.implementation?.compatible, true);
    assert.equal(accepted.implementation?.boundHash, before.availableHash);
  } finally {
    await other.close();
  }
});

test('tool opt-ins enter the hash only when the channel enabled the experiment, spelled as the fingerprint spells them', () => {
  const opted = [alpha({ maxLifetimeMs: 30_000 }), beta({ allowDetach: true })];
  // 未启用实验的通道:可用工具的 opt-in 不进入哈希,与无配置完全相同。
  const closed = interactiveDescriptor(chat(), opted);
  assert.equal(implementationHash(closed), LEGACY_INTERACTIVE_HASH);
  assert.equal('backgroundTools' in closed, false);
  // 启用了实验但没有一项 opt-in(或调用方未传):同样不写,两者哈希相同。
  const enabled = chat({ maxTasks: 4 });
  assert.equal('backgroundTools' in interactiveDescriptor(enabled, [alpha(), beta()]), false);
  assert.equal('backgroundTools' in interactiveDescriptor(enabled), false);
  assert.equal(implementationHash(interactiveDescriptor(enabled)), implementationHash(interactiveDescriptor(enabled, [alpha(), beta()])));
  // 至少一项 opt-in 才写:按名排序、重名去重、只写策略,与指纹的拼写一致,传入顺序无关。
  const descriptor = interactiveDescriptor(enabled, [opted[1], alpha(), ...opted]);
  assert.deepEqual(descriptor.backgroundTools, { alpha: { maxLifetimeMs: 30_000 }, beta: { allowDetach: true } });
  assert.deepEqual(Object.keys(descriptor.backgroundTools as Record<string, unknown>), ['alpha', 'beta']);
  assert.equal(implementationHash(descriptor), implementationHash(interactiveDescriptor(enabled, opted)));
  // 显式 undefined 视同省略;任一工具策略变化都是另一份部署。
  const spelled: ToolDefinition = { ...alpha({ maxLifetimeMs: 30_000 }), background: { maxLifetimeMs: 30_000, allowDetach: undefined } };
  assert.equal(implementationHash(interactiveDescriptor(enabled, [spelled, opted[1]])), implementationHash(descriptor));
  const changed = implementationHash(interactiveDescriptor(enabled, [alpha({ maxLifetimeMs: 60_000 }), opted[1]]));
  assert.notEqual(changed, implementationHash(descriptor));
  assert.notEqual(implementationHash(descriptor), implementationHash(interactiveDescriptor(enabled)));
});

test('an assembled server binds the opted-in tool policies; a changed tool policy is another deployment', async t => {
  // 装配与刷新都把该通道 main face ∪ delegation face 中声明了 background 的定义交给描述符。
  const dataDir = volume(t);
  const target = { channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL };
  const first = assemble(dataDir, chat({ maxTasks: 4 }), [alpha({ maxLifetimeMs: 30_000 }), beta()]);
  let policyHash: string | undefined;
  try {
    const created = first.createSession(target);
    policyHash = created.view().implementation?.boundHash;
    assert.notEqual(policyHash, implementationHash(interactiveDescriptor(chat({ maxTasks: 4 }))));
  } finally {
    await first.close();
  }
  // 相同策略的再部署给出同一哈希;工具策略变化的再部署让旧会话不兼容。
  const same = assemble(dataDir, chat({ maxTasks: 4 }), [beta(), alpha({ maxLifetimeMs: 30_000 })]);
  try {
    assert.equal(same.openSession(target).view().implementation?.availableHash, policyHash);
  } finally {
    await same.close();
  }
  const changed = assemble(dataDir, chat({ maxTasks: 4 }), [alpha({ maxLifetimeMs: 60_000 }), beta()]);
  try {
    const view = changed.openSession(target).view().implementation!;
    assert.notEqual(view.availableHash, policyHash);
    assert.equal(view.compatible, false);
  } finally {
    await changed.close();
  }
  // 未启用实验的通道忽略工具 opt-in:哈希回到引入 background 之前。
  const closed = assemble(dataDir, chat(), [alpha({ maxLifetimeMs: 30_000 }), beta()]);
  try {
    assert.equal(closed.createSession({ ...target, sessionId: randomUUID() }).view().implementation?.boundHash, LEGACY_INTERACTIVE_HASH);
  } finally {
    await closed.close();
  }
});