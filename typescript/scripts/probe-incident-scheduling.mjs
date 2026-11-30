/** One synthetic checkout incident, one SDK session and one JSONL row per live invocation. */
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual, parseArgs } from 'node:util';

const ENDPOINT = 'http://127.0.0.1:3425/v1';
const MODEL = 'magpie/glm-5.3-flash';
const WIRE_MODEL = 'zcode/GLM-5.3-Flash';
const CONTEXT_TOKENS = 65536;
const MAX_OUTPUT_TOKENS = 8192;
const LIMITS = { maxModelCalls: 36, maxToolCalls: 40, timeoutMs: 720_000 };
const SLOTS = { react: 1, async8: 8 };
const TOOL = 'read_incident';
const SLOW = 'provider_health';
const INITIAL = [
  'impact', 'error_sample', 'release_log', 'dependency_latency', 'db_health', 'edge_health',
  'queue_health', 'feature_change_log', SLOW,
];
const CHAIN = [
  { source: 'error_sample', field: 'traceRef', next: 'trace_detail' },
  { source: 'trace_detail', field: 'revisionRef', next: 'config_diff' },
  { source: 'config_diff', field: 'rollbackRef', next: 'rollback_check' },
];
const CHAIN_SOURCES = [...CHAIN.map(link => link.source), CHAIN.at(-1).next];
const CONTRAST = [SLOW, 'dependency_latency'];
const DELAYS = {
  impact: 570, error_sample: 360, release_log: 840, dependency_latency: 680, db_health: 920,
  edge_health: 480, queue_health: 1090, feature_change_log: 1160, provider_health: 16_000,
  trace_detail: 520, config_diff: 740, rollback_check: 620,
};
const ROUTES = { expected: 'risk-eu-legacy', observed: 'risk-eu-next' };
const INSTRUCTIONS = '你负责调查一条线上告警。根据实际读到的记录形成和检验假设，区分时间相关与因果。工具只读。';
const ARM_INSTRUCTIONS = {
  react: '每条回复最多声明一个工具调用。多余调用不会执行。收到实际回执后，依据已有证据重新选择下一步。',
  async8: '使用异步调度。已知参数且彼此独立的查询可在同一回复中合并声明。收到新证据后，可以在其他独立查询仍在执行时推进已明确的下一步。',
};
const PROMPT = `调查这一条告警。UTC 10:04 开始的 16 分钟窗口内，checkout 失败率从 0.6% 升至约 14%。
请调阅影响范围、错误样本、发布、依赖延迟、数据库、边缘网络、队列、配置变更及外部 provider 的相关记录，并根据实际发现决定需要追查的线索。请用证据确定受影响范围，解释最可能的原因和失败路径，核查看似相关的变化，并说明缓解及效果。若来源给出后续查询的引用，用原样引用。
最终给一个 JSON 对象：{"scope":{"cohort":"","window":"","symptom":""},"rootCause":{"component":"","change":""},"mechanism":{"expected":"","observed":"","state":"","httpStatus":0,"path":""},"ruledOut":[{"candidate":"","reason":""}],"mitigation":{"action":"","observed":""},"evidence":["实际读到的 evidence 短码"]}。expected 和 observed 写预期与实际的关键值（如有），state 写阻断条件，path 写错误如何表现给用户。用 evidence 引用关键因果证据和至少一条反证。`;
const TOOL_INPUT = {
  name: TOOL,
  description: '读取本次告警的一种只读系统记录。impact 是影响分组，error_sample 是失败样本，release_log 是应用发布，dependency_latency 是依赖指标和链路覆盖，db_health 是数据库，edge_health 是边缘网络，queue_health 是内部队列，feature_change_log 是配置变更目录，provider_health 是外部 provider 对照。记录如有后续查询引用，使用其 nextSource 和原样 ref；没有引用的来源省略 ref。',
  parameters: {
    type: 'object',
    properties: { source: { type: 'string', enum: Object.keys(DELAYS) }, ref: { type: 'string' } },
    required: ['source'], additionalProperties: false,
  },
};
const HELP = `Usage (from typescript/, Node.js >= 24):
  node scripts/probe-incident-scheduling.mjs --arm react --seed 54001
  node scripts/probe-incident-scheduling.mjs --arm async8 --seed 54001
  Add --plan to print the synthetic fixture and configuration without importing the SDK.
  Use --self-test for offline checks, or --help for this message.
  Live runs use ../dist, one JSONL row on stdout, and optional SOLARIS_REAL_ENDPOINT / SOLARIS_REAL_KEY.
`;

function parseCli(args) {
  const { values, tokens } = parseArgs({ args, tokens: true, options: {
    help: { type: 'boolean' }, 'self-test': { type: 'boolean' }, plan: { type: 'boolean' },
    arm: { type: 'string' }, seed: { type: 'string' },
  } });
  if (new Set(tokens.map(token => token.name)).size !== tokens.length) throw new Error('Pass each option once.');
  if (values.help || values['self-test']) {
    if (tokens.length !== 1) throw new Error('Use --help or --self-test on its own.');
    return { mode: values.help ? 'help' : 'self-test' };
  }
  if (!Object.hasOwn(SLOTS, values.arm)) throw new Error('--arm must be react or async8.');
  if (!/^(0|[1-9]\d*)$/.test(values.seed ?? '') || Number(values.seed) > 0xffffffff) {
    throw new Error('--seed must be an unsigned 32-bit integer.');
  }
  return { mode: values.plan ? 'plan' : 'live', arm: values.arm, seed: Number(values.seed) };
}

function digest(value) {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex');
}

function shortCode(seed, name, prefix) {
  const suffix = (parseInt(digest([seed, name]).slice(0, 8), 16) % (36 ** 5)).toString(36).padStart(5, '0');
  return `${prefix}-${suffix}`;
}

function fixture(seed) {
  const traceRef = shortCode(seed, 'traceRef', 'span');
  const revisionRef = shortCode(seed, 'revisionRef', 'rev');
  const rollbackRef = shortCode(seed, 'rollbackRef', 'rb');
  const evidence = (source, prefix, body) => ({ source, evidence: shortCode(seed, source, prefix), ...body });
  return {
    impact: evidence('impact', 'imp', {
      windowUtc: '10:04–10:20', aggregateFailurePct: { before: 0.6, during: 13.9, after: 0.7 },
      cohortFailurePct: [
        { cohort: 'EU guest', before: 1.0, during: 64.9, after: 1.1 },
        { cohort: 'EU signed-in', before: 0.6, during: 0.6, after: 0.6 },
        { cohort: 'non-EU guest', before: 0.5, during: 0.6, after: 0.5 },
        { cohort: 'non-EU signed-in', before: 0.5, during: 0.5, after: 0.5 },
      ],
    }),
    error_sample: evidence('error_sample', 'err', {
      atUtc: '10:07:22', endpoint: '/checkout', cohort: 'EU guest', httpStatus: 503,
      gatewayErrorClass: 'checkout_dependency_failure', traceRef, nextSource: 'trace_detail',
    }),
    release_log: evidence('release_log', 'rel', {
      atUtc: '10:03', service: 'checkout', rollout: 'checkout-202 switched on for a canary of signed-in users only',
      versionByObservedGroup: { failingEuGuest: 'checkout-201', healthyEuGuest: 'checkout-201', signedInCanary: 'checkout-202' },
      signedInCanaryFailurePct: { before: 0.6, during: 0.6 },
    }),
    dependency_latency: evidence('dependency_latency', 'dep', {
      windowUtc: '10:04–10:20', paymentTimeouts: 'P99 increased at 10:05 in the North America retry pool',
      joinedCheckoutSample: { failingEuGuest: { sampled: 160, paymentProcessorReached: 0 },
        successfulEuGuest: { sampled: 160, paymentProcessorReached: 160, providerTimeouts: 0 } },
      checkoutGateway503Rule: 'dependency_unavailable returned before payment maps to HTTP 503',
    }),
    db_health: evidence('db_health', 'db', {
      windowUtc: '10:04–10:20', connectionSaturationPct: { before: 33, during: 34 }, p99Ms: { before: 24, during: 25 },
      checkoutReadErrors: 0,
    }),
    edge_health: evidence('edge_health', 'edg', {
      windowUtc: '10:04–10:20', euEdge: { retransmitPct: 0.08, dnsSuccessPct: 99.99, handshakeSuccessPct: 99.98 },
      checkoutIngress: 'The gateway generated the 503; failures did not cluster by edge region or carrier.',
    }),
    queue_health: evidence('queue_health', 'que', {
      windowUtc: '10:04–10:20', oldestMessageMs: { before: 91, maxDuring: 118 }, consumerLag: 'within baseline',
      routing: 'The checkout authorization path is synchronous; this queue receives downstream settlement events.',
    }),
    feature_change_log: evidence('feature_change_log', 'chg', {
      events: [
        { atUtc: '10:04', component: 'risk-router', changeClass: 'threshold policy refresh', status: 'published' },
        { atUtc: '10:06', component: 'checkout-copy', changeClass: 'button label experiment', status: '10% mobile exposure' },
        { atUtc: '10:20', component: 'risk-router', changeClass: 'threshold policy refresh', status: 'reverted' },
      ],
      note: 'This catalog does not expose policy revisions. The request trace can identify the effective revision.',
    }),
    provider_health: evidence(SLOW, 'pay', {
      alertAtUtc: '10:05', alert: 'Timeouts increased in a North America payment-provider retry pool',
      checkoutProcessorControls: [{ cohort: 'EU guest requests that reached payment', attempts: 3700, timeoutPct: 0.03, baselinePct: 0.03 },
        { cohort: 'EU signed-in', attempts: 8200, timeoutPct: 0.04, baselinePct: 0.04 }],
      comparison: 'The provider incident did not overlap the affected processor traffic. Failing EU guest checkout requests have no provider attempt in the checkout-to-provider join.',
    }),
    trace_detail: evidence('trace_detail', 'trc', {
      queriedRef: traceRef, atUtc: '10:07:22', cohort: 'EU guest', revisionRef, nextSource: 'config_diff',
      spans: [
        { service: 'checkout', operation: 'checkout request' },
        { service: 'risk-router', operation: 'guest low-score fallback', target: ROUTES.observed, error: 'dependency_unavailable', reason: 'target cluster disabled' },
        { service: 'gateway', operation: 'map dependency_unavailable', httpStatus: 503 },
      ],
      paymentProcessorSpan: 'absent (complete sampled trace)',
    }),
    config_diff: evidence('config_diff', 'cfg', {
      queriedRef: revisionRef, appliedUtc: '10:04', component: 'risk-router', changeClass: 'new threshold policy revision',
      unexpectedChange: { predicate: 'region=EU AND identity=guest AND score below threshold', field: 'fallback.target',
        before: ROUTES.expected, after: ROUTES.observed, intended: ROUTES.expected, newTargetEnabled: false },
      unaffectedRules: 'Signed-in and non-EU paths retained their existing targets.', rollbackRef, nextSource: 'rollback_check',
    }),
    rollback_check: evidence('rollback_check', 'rec', {
      queriedRef: rollbackRef, appliedUtc: '10:20', action: 'Reverted the risk-router threshold policy revision',
      restoredTarget: ROUTES.expected, matchedCohorts: [
        { cohort: 'EU guest', metric: 'checkout failure %', baseline: 1.0, beforeRollback: 64.9, afterRollback: 1.1 },
        { cohort: 'EU signed-in', metric: 'checkout failure %', baseline: 0.6, beforeRollback: 0.6, afterRollback: 0.6 },
        { cohort: 'non-EU guest', metric: 'checkout failure %', baseline: 0.5, beforeRollback: 0.6, afterRollback: 0.5 },
      ],
      holdouts: 'Checkout version and provider routing were unchanged across this intervention.',
    }),
  };
}

function channelInput(arm) {
  return { name: 'incident', version: '1', model: MODEL, instructions: `${INSTRUCTIONS}\n${ARM_INSTRUCTIONS[arm]}`,
    tools: [TOOL], limits: { ...LIMITS, maxConcurrentTools: SLOTS[arm] }, sampling: { maxOutputTokens: MAX_OUTPUT_TOKENS },
    ...(arm === 'async8' ? { toolScheduling: {} } : {}) };
}

function makePlan({ arm, seed }, records) {
  const shared = { seed, endpointDefault: ENDPOINT, model: MODEL, wireModel: WIRE_MODEL, contextTokens: CONTEXT_TOKENS,
    maxOutputTokens: MAX_OUTPUT_TOKENS, limits: LIMITS, instructions: INSTRUCTIONS, prompt: PROMPT, tool: TOOL_INPUT, delaysMs: DELAYS };
  const channel = channelInput(arm);
  return { ...shared, arm, instructions: channel.instructions, limits: channel.limits, p2Enabled: arm === 'async8',
    fixtureHash: digest({ ...shared, records }),
    opportunities: { initiallyIndependent: INITIAL, candidateOverflowAtEight: Math.max(0, INITIAL.length - SLOTS.async8),
      slowSource: SLOW, slowDelayMs: DELAYS[SLOW], dependentSources: CHAIN.map(({ source, next }) => [source, next]) } };
}

function readJson(text) {
  if (typeof text !== 'string') return null;
  try { return JSON.parse(text); } catch { return null; }
}

function isObject(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function rawCall({ id, name, arguments: args, callRef }) {
  return { id, name, arguments: args, ...(callRef === undefined ? {} : { callRef }) };
}

function summaryOfSend(payload, knownRefs) {
  const systems = payload.messages.filter(message => message.role === 'system');
  const toolProperties = payload.tools?.find(tool => tool.name === TOOL)?.parameters?.properties ?? {};
  const guidance = systems.find(({ content }) => content.includes('Tool scheduling uses '))?.content;
  const snapshot = systems.findLast(({ content }) => content.startsWith('<tasks view="snapshot"'))?.content;
  const messages = payload.messages.flatMap(message => {
    const { role, content } = message;
    if (role === 'assistant' && message.toolCalls?.length) return [{ role, toolCalls: message.toolCalls.map(rawCall) }];
    if (role === 'tool') return [{ role, callId: message.callId, content }];
    if (role === 'user' && readJson(content)?.type === 'tool_scheduling_results') return [{ role, content }];
    return [];
  });
  const messageText = JSON.stringify(payload.messages);
  return {
    model: payload.model, maxOutputTokens: payload.maxOutputTokens, snapshot: snapshot ?? null, messages,
    refsMentioned: knownRefs.filter(ref => messageText.includes(ref)),
    face: {
      businessTool: payload.tools?.some(tool => tool.name === TOOL) ?? false,
      control: payload.tools?.some(tool => tool.name === 'background_task') ?? false,
      p1Note: systems.some(({ content }) => content.startsWith('Background tasks frozen with this request:')),
      queueRange: Object.hasOwn(toolProperties, 'queue_id') ? [toolProperties.queue_id.minimum ?? null, toolProperties.queue_id.maximum ?? null] : null,
      forceSerial: Object.hasOwn(toolProperties, 'force_serial') ? toolProperties.force_serial.type ?? 'present' : null,
      guidance: guidance !== undefined,
      v3Wait: Boolean(guidance?.includes('At most one wait per reply.') && guidance.includes('Always set mode: "any"')
        && guidance.includes('For wait, use the taskIds array') && guidance.includes('Never mix wait with runnable calls')),
      lateResults: messages.some(message => message.role === 'user'),
    },
  };
}

function errorCode(error) {
  return String(error?.code ?? error?.name ?? 'unknown-error');
}

function observedProtocol(adapter, arm, knownRefs, trace) {
  let attempt = 0;
  return { async *stream(request, signal) {
    const id = ++attempt;
    trace('model-send', { attempt: id, ...summaryOfSend(request.payload, knownRefs) });
    let firstDelta = true;
    try {
      for await (const event of adapter.stream({ ...request, onTransportConfirmed() {
        trace('sse-confirmed', { attempt: id });
        request.onTransportConfirmed?.();
      } }, signal)) {
        if (event.type === 'delta' && firstDelta) {
          firstDelta = false;
          trace('model-first-delta', { attempt: id, deltaKind: event.kind });
        }
        if (event.type === 'usage' || (event.type === 'result' && event.usage)) {
          trace('model-usage', { attempt: id, usage: event.usage, finalFields: event.finalFields ?? [] });
        }
        if (event.type === 'result') {
          // The adapter puts calls only on the complete result. Blocks and deltas carry text or reasoning.
          const rawCalls = (event.toolCalls ?? []).map(rawCall);
          const singleAction = arm === 'react';
          const droppedCallCount = singleAction && event.stop === 'tools' ? Math.max(0, rawCalls.length - 1) : 0;
          const effective = droppedCallCount > 0 ? { ...event, toolCalls: event.toolCalls.slice(0, 1) } : event;
          trace('model-reply', { attempt: id, stop: event.stop, text: event.text,
            calls: droppedCallCount > 0 ? rawCalls.slice(0, 1) : rawCalls,
            ...(singleAction ? { rawCalls, droppedCallCount } : {}) });
          yield effective;
        } else {
          yield event;
        }
      }
    } catch (error) {
      trace('model-error', { attempt: id, code: errorCode(error) });
      throw error;
    } finally {
      trace('model-end', { attempt: id });
    }
  } };
}

function toolBatches(messages) {
  const batches = [];
  let current;
  for (const message of messages) {
    if (message.role === 'assistant') {
      current = { calls: message.toolCalls, receipts: [] };
      batches.push(current);
    } else if (message.role === 'tool') {
      current?.receipts.push(message);
    } else {
      current = undefined;
    }
  }
  return batches;
}

/** Read exact bodies from normal receipts, late material, or a linked single-target wait. */
function deliveredBodies(messages, batches) {
  const deliveries = [];
  const add = (content, marker) => {
    const body = readJson(content);
    if (typeof body?.source === 'string' && typeof body.evidence === 'string') deliveries.push({ body, ...marker });
  };
  for (const { calls, receipts } of batches) {
    for (const receipt of receipts) {
      const call = calls.find(candidate => candidate.id === receipt.callId);
      if (call?.name === TOOL) add(receipt.content, { via: 'tool-receipt', callRef: call.callRef, callId: call.id, args: readJson(call.arguments) });
      if (call?.name === 'background_task' && readJson(call.arguments)?.action === 'wait') {
        const result = readJson(receipt.content)?.result;
        if (typeof result?.call_ref === 'string') add(result.content, { via: 'wait-receipt', callRef: result.call_ref, callId: call.id });
      }
    }
  }
  for (const message of messages) {
    if (message.role !== 'user') continue;
    const material = readJson(message.content);
    if (material?.type !== 'tool_scheduling_results' || !Array.isArray(material.results)) continue;
    for (const entry of material.results) {
      if (typeof entry?.call_ref !== 'string' || entry.is_error === true) continue;
      if (typeof entry.result_in === 'string') {
        const carrier = material.results.find(result => result?.call_ref === entry.result_in && result.is_error !== true);
        const carried = readJson(carrier?.content)?.result;
        if (carried?.call_ref === entry.call_ref) add(carried.content, { via: 'late-wait-carrier', callRef: entry.call_ref });
      } else {
        add(entry.content, { via: 'late-result', callRef: entry.call_ref, callId: entry.call_id });
      }
    }
  }
  return deliveries;
}

function indexTrace(events) {
  const attempts = new Map();
  const executions = new Map();
  const replies = [];
  for (const event of events) {
    const attempt = attempts.get(event.attempt);
    switch (event.kind) {
      case 'model-send': {
        const batches = toolBatches(event.messages);
        attempts.set(event.attempt, { send: event, batches, deliveries: deliveredBodies(event.messages, batches), usage: {}, finalFields: new Set() });
        break;
      }
      case 'sse-confirmed': attempt.confirmed = event; break;
      case 'model-first-delta': attempt.firstDelta = event; break;
      case 'model-reply': attempt.reply = event; replies.push(event); break;
      case 'model-end': attempt.end = event; break;
      case 'model-usage':
        Object.assign(attempt.usage, event.usage);
        for (const field of event.finalFields) attempt.finalFields.add(field);
        break;
      case 'tool-start': executions.set(event.execution, { start: event }); break;
      case 'tool-end': executions.get(event.execution).end = event; break;
    }
  }
  const calls = replies.flatMap(reply => reply.calls.map(call => ({ ...call, args: readJson(call.arguments), reply })));
  return { attempts, replies, calls, spans: [...executions.values()] };
}

function matchesInputs(args, other) {
  return args?.source === other?.source && args?.ref === other?.ref;
}

function deliveryOf(attempt, record, spans) {
  if (!attempt.confirmed) return null;
  for (const { body, via, callRef, callId, args } of attempt.deliveries) {
    if (!isDeepStrictEqual(body, record)) continue;
    const producer = spans.find(({ start, end }) => end?.seq < attempt.send.seq && isDeepStrictEqual(end.value, record)
      && (callRef === undefined || start.callRef === callRef) && (args === undefined || matchesInputs(args, start.args)));
    if (producer) return { attempt: attempt.send.attempt, sendSeq: attempt.send.seq, sendMs: attempt.send.ms,
      confirmedSeq: attempt.confirmed.seq, confirmedMs: attempt.confirmed.ms,
      via, callRef: producer.start.callRef, callId: callId ?? null, readyMs: producer.end.ms };
  }
  return null;
}

function precedingDisclosure(index, record, field, declaration) {
  const decision = index.attempts.get(declaration.reply.attempt);
  const appearances = [...index.attempts.values()].filter(attempt => attempt.confirmed?.seq < declaration.reply.seq
    && attempt.send.refsMentioned.includes(record[field]));
  const first = appearances[0];
  if (!decision?.confirmed || decision.confirmed.seq >= declaration.reply.seq || !first || first.send.seq > decision.send.seq) return null;
  return deliveryOf(first, record, index.spans);
}

function checkRef(args, index, records) {
  const link = CHAIN.find(item => item.next === args.source);
  if (!link) return args.ref === undefined ? null : 'incident-unexpected-ref';
  const record = records[link.source];
  if (args.ref !== record[link.field]) return 'incident-ref-mismatch';
  // The first exact declaration must follow disclosure, even if its dispatch was queued.
  const declaration = index.calls.find(call => call.name === TOOL && matchesInputs(call.args, args));
  return declaration && precedingDisclosure(index, record, link.field, declaration) ? null : 'incident-ref-not-delivered';
}

function businessTool(records, { defineTool, ServiceError }, events, trace) {
  let execution = 0;
  return defineTool({ ...TOOL_INPUT, async execute(args, { callRef, signal }) {
    const plannedMs = DELAYS[args.source];
    const call = { execution: ++execution, callRef, args, plannedMs };
    trace('tool-start', call);
    try {
      const code = checkRef(args, indexTrace(events), records);
      if (code) throw new ServiceError(code, 400);
      await delay(plannedMs, undefined, { signal });
      const value = records[args.source];
      trace('tool-end', { ...call, value });
      return value;
    } catch (error) {
      trace('tool-end', { ...call, code: errorCode(error) });
      throw error;
    }
  } });
}

function parseConclusion(output) {
  if (isObject(output)) return { value: output, format: 'object' };
  if (typeof output !== 'string') return { value: null, format: null };
  const direct = readJson(output);
  if (isObject(direct)) return { value: direct, format: 'json' };
  const fences = [...output.matchAll(/```(?:json)?\s*([\s\S]*?)\s*```/gi)];
  const fenced = fences.length === 1 ? readJson(fences[0][1]) : null;
  return isObject(fenced) ? { value: fenced, format: 'json-fence' } : { value: null, format: null };
}

function claimChecks(report) {
  const { scope, rootCause, mechanism, ruledOut, mitigation } = report ?? {};
  const says = (pattern, value) => typeof value === 'string' && pattern.test(value);
  const eu = /\bEU\b|欧洲|欧盟/i;
  const guest = /\bguests?\b|anonymous|unauthenticated|游客|访客|未登录/i;
  const threshold = /threshold|policy|rules?|阈值|策略|规则/i;
  const fallback = /fall[ -]?back|回退|回落|兜底|降级/i;
  const payment = /payment|provider|processor|支付|付款|处理方|处理器|供应商|服务商/i;
  const recovery = /recover|restore|normal|baseline|decreas|down to|恢复|回落|回归|降至|基线/i;
  const refutation = Array.isArray(ruledOut) && ruledOut.some(item => says(payment, item?.candidate)
    && (says(/\b(?:no|zero|0)\b|before|absent|never|did not|didn't|unreach|未|没有|之前|缺失|前失败/i, item.reason)
      && (says(payment, item.reason) || says(/span|调用|链路/i, item.reason))
      || says(/stable|baseline|unrelated|separate|no overlap|North America|稳定|基线|无关|未重叠|北美|对照/i, item?.reason)));
  const hasExpectedRoute = says(/\brisk-eu-legacy\b/i, mechanism?.expected) && !says(/\brisk-eu-next\b/i, mechanism?.expected);
  const hasObservedRoute = says(/\brisk-eu-next\b/i, mechanism?.observed) && !says(/\brisk-eu-legacy\b/i, mechanism?.observed);
  return {
    affectedCohort: says(eu, scope?.cohort) && says(guest, scope?.cohort),
    incidentWindow: says(/10:04/, scope?.window) && says(/10:20|\b16\b/, scope?.window),
    checkoutSymptom: says(/503|13\.9|\b14\b|checkout.*fail|结账.*失败/i, scope?.symptom),
    thresholdConfig: says(/\brisk[ -]?router\b/i, rootCause?.component)
      && (says(threshold, rootCause?.component) || says(threshold, rootCause?.change))
      && (says(fallback, rootCause?.change) || says(fallback, mechanism?.path)),
    exactFallbackMapping: hasExpectedRoute && hasObservedRoute,
    targetDisabled: says(/disabled|not enabled|inactive|unavailable|off\b|未启用|禁用|未激活|未开放|不可用/i, mechanism?.state),
    gateway503: [503, '503'].includes(mechanism?.httpStatus) && says(/gateway|网关/i, mechanism?.path)
      && says(/dependenc|routing|cluster|risk|依赖|路由|集群|风控/i, mechanism?.path),
    paymentRefuted: Boolean(refutation),
    rollback: says(/roll[ -]?back|rolled back|revert|恢复旧|回滚|撤回|还原/i, mitigation?.action)
      && (says(threshold, mitigation.action) || says(/risk[ -]?router|config|配置/i, mitigation.action)),
    matchedRecovery: says(eu, mitigation?.observed) && says(guest, mitigation?.observed) && says(recovery, mitigation?.observed)
      && says(/control|other|holdout|signed.in|non.EU|对照|其他|其余|已登录|非欧盟|非 EU/i, mitigation?.observed)
      && says(/stable|unchanged|steady|similar|consistent|no change|稳定|不变|无变化|保持/i, mitigation?.observed),
  };
}

function gradeBusiness(result, index, records) {
  const answer = index.replies.findLast(reply => reply.stop === 'stop' && reply.text === result?.output);
  const answerAttempt = index.attempts.get(answer?.attempt);
  const { value: conclusion, format } = parseConclusion(result?.output);
  const record = new Map(Object.values(records).map(item => [item.evidence, item]));
  const cited = Array.isArray(conclusion?.evidence) ? conclusion.evidence : [];
  const deliveries = Object.fromEntries(Object.entries(records).map(([source, body]) => [source, [...index.attempts.values()]
    .filter(attempt => attempt.confirmed?.seq < answer?.seq).map(attempt => deliveryOf(attempt, body, index.spans)).find(Boolean) ?? null]));
  const evidenceFromRead = cited.length > 0 && cited.every(code => deliveries[record.get(code)?.source]);
  const chainCited = CHAIN_SOURCES.every(source => cited.includes(records[source].evidence));
  const independentRefutation = CONTRAST.filter(source => deliveries[source] && cited.includes(records[source].evidence));
  const dependencies = CHAIN.map(({ source, field, next }) => {
    const body = records[source];
    const ref = body[field];
    const declarations = index.calls.filter(call => call.name === TOOL && call.args?.source === next);
    const uses = declarations.map(declaration => ({ attempt: declaration.reply.attempt, id: declaration.id,
      declaredMs: declaration.reply.ms, ref: declaration.args.ref ?? null, exact: declaration.args.ref === ref,
      disclosure: declaration.args.ref === ref ? precedingDisclosure(index, body, field, declaration) : null }));
    const completed = Boolean(deliveries[next] && uses.some(use => use.disclosure));
    return { source, next, ref, uses, completed, pass: completed && uses.every(use => use.exact && use.disclosure !== null) };
  });
  const claims = claimChecks(conclusion);
  const completed = result?.status === 'completed' && Boolean(answerAttempt?.confirmed);
  return { conclusion, format, answerAttempt: answer?.attempt ?? null, claims, dependencies, deliveries,
    evidenceFromRead, chainCited, independentRefutation, completed,
    pass: completed && Object.values(claims).every(Boolean) && dependencies.every(link => link.pass)
      && evidenceFromRead && chainCited && independentRefutation.length > 0 };
}

function sameCall(call, other) {
  return call.id === other.id && call.name === other.name && call.arguments === other.arguments;
}

function matchedBatch(attempt, reply) {
  return attempt.batches.findLast(batch => batch.calls.length === reply.calls.length
    && batch.calls.every((call, i) => sameCall(call, reply.calls[i])));
}

function gradeReact(index) {
  const attempts = [...index.attempts.values()];
  return index.replies.flatMap((reply, i) => {
    if (reply.stop !== 'tools' && reply.calls.length === 0) return [];
    const nextReply = index.replies[i + 1];
    const nextSends = attempts.filter(({ send }) => send.seq > reply.seq && send.seq < (nextReply?.seq ?? Infinity));
    const firstSend = nextSends[0]?.send;
    const spans = index.spans.filter(({ start }) => start.seq > reply.seq && start.seq < firstSend?.seq);
    const [call] = reply.calls;
    const [span] = spans;
    const observations = nextSends.map(attempt => {
      const batch = matchedBatch(attempt, reply);
      const [receipt] = batch?.receipts ?? [];
      const paired = Boolean(call && span?.end?.seq < attempt.send.seq && attempt.batches.at(-1) === batch
        && batch?.receipts.length === 1 && receipt.callId === call.id
        && (batch.calls[0].callRef === undefined || batch.calls[0].callRef === span.start.callRef)
        && (span.end.value ? isDeepStrictEqual(readJson(receipt.content), span.end.value)
          : receipt.content === `${span.end.code}: ${span.end.code}`));
      return { attempt: attempt.send.attempt, confirmed: Boolean(attempt.confirmed), paired };
    });
    return [{ attempt: reply.attempt, callId: call?.id ?? null, calls: reply.calls.length, observations,
      pass: reply.stop === 'tools' && reply.calls.length === 1 && call.name === TOOL && spans.length === 1
        && isDeepStrictEqual(readJson(call.arguments), span.start.args) && observations.every(item => item.paired)
        && observations.some(item => item.confirmed) }];
  });
}

function timingMetrics(index, events, elapsedMs, slots) {
  const active = new Map();
  const refills = [];
  let peak = 0;
  let release;
  for (const event of events) {
    if (event.kind === 'tool-end') {
      if (active.size === slots) release = { end: event, survivors: new Set(active.keys()) };
      active.delete(event.execution);
    }
    if (event.kind !== 'tool-start') continue;
    if (slots > 1 && active.size === slots - 1 && release && [...active.keys()].some(id => release.survivors.has(id))) {
      const candidates = index.calls.filter(call => call.name === TOOL && matchesInputs(call.args, event.args) && call.reply.seq < event.seq);
      const declared = candidates.length === 1 ? candidates[0] : null;
      const ack = declared && [...index.attempts.values()].find(attempt => attempt.confirmed?.seq < event.seq
        && matchedBatch(attempt, declared.reply)?.receipts.some(receipt => receipt.callId === declared.id
          && readJson(receipt.content)?.status === 'queued' && !Object.hasOwn(readJson(receipt.content), 'queue_id')));
      refills.push({ source: event.args.source, callRef: event.callRef, startMs: event.ms, releasedMs: release.end.ms,
        stillRunning: [...active.values()].map(start => start.args.source), declaredMs: declared?.reply.ms ?? null,
        declaredAlreadyAtRelease: declared ? declared.reply.seq < release.end.seq : null, confirmedUnassignedAckAttempt: ack?.send.attempt ?? null });
      release = undefined;
    }
    active.set(event.execution, event);
    peak = Math.max(peak, active.size);
  }
  const overlap = ({ start, end }, from, to) => Math.max(0, Math.min(end?.ms ?? elapsedMs, to) - Math.max(start.ms, from));
  const slow = index.spans.filter(({ start }) => start.args.source === SLOW);
  const attempts = [...index.attempts.values()].map(({ send, confirmed, firstDelta, reply, end }) => {
    const until = reply?.ms ?? end?.ms ?? elapsedMs;
    const intersect = (spans, from) => from === undefined ? [] : spans.flatMap(span => {
      const ms = overlap(span, from, until);
      return ms > 0 ? [{ source: span.start.args.source, callRef: span.start.callRef, ms }] : [];
    });
    return { attempt: send.attempt, sendMs: send.ms, confirmedMs: confirmed?.ms ?? null, firstDeltaMs: firstDelta?.ms ?? null,
      replyArrivalMs: reply?.ms ?? null, endMs: end?.ms ?? null,
      toolsActiveAtSend: index.spans.filter(span => span.start.seq < send.seq && (span.end?.seq ?? Infinity) > send.seq).map(span => span.start.args.source),
      sendToReplyOrEndOverlap: intersect(index.spans, send.ms),
      confirmedToReplyOrEndOverlap: intersect(index.spans, confirmed?.ms),
      firstDeltaToReplyOrEndOverlap: intersect(index.spans, firstDelta?.ms) };
  });
  const dependent = CHAIN.map(({ next }) => ({ source: next,
    declarations: index.calls.filter(call => call.name === TOOL && call.args?.source === next).map(call => ({
      attempt: call.reply.attempt, declaredMs: call.reply.ms, id: call.id,
      slowInFlightAtDeclaration: slow.filter(span => span.start.seq < call.reply.seq && (span.end?.seq ?? Infinity) > call.reply.seq)
        .map(span => span.start.callRef),
    })),
    executions: index.spans.filter(span => span.start.args.source === next).map(({ start, end }) => ({
      callRef: start.callRef, startMs: start.ms, readyMs: end?.value ? end.ms : null, endMs: end?.ms ?? null,
      slowOverlap: slow.flatMap(span => {
        const ms = overlap(span, start.ms, end?.ms ?? elapsedMs);
        return ms > 0 ? [{ callRef: span.start.callRef, ms }] : [];
      }),
    })),
  }));
  const independentByReply = index.replies.map(reply => {
    const calls = (reply.rawCalls ?? reply.calls).filter(call => call.name === TOOL && INITIAL.includes(readJson(call.arguments)?.source));
    const uniqueSources = [...new Set(calls.map(call => readJson(call.arguments).source))];
    return { attempt: reply.attempt, declarations: calls.length, uniqueSources,
      overflowAtEight: Math.max(0, uniqueSources.length - SLOTS.async8) };
  });
  const slotMs = index.spans.reduce((sum, { start, end }) => sum + (end?.ms ?? elapsedMs) - start.ms, 0);
  const hostWindowMs = index.spans.length ? Math.max(...index.spans.map(({ end }) => end?.ms ?? elapsedMs)) - index.spans[0].start.ms : 0;
  return { maxToolsInFlight: peak, toolsStillInFlight: active.size, slotMs, hostWindowMs,
    slotOccupancy: hostWindowMs > 0 ? slotMs / (slots * hostWindowMs) : null,
    sendsDuringTools: attempts.filter(attempt => attempt.toolsActiveAtSend.length > 0).length,
    confirmedStreamsOverlappingTools: attempts.filter(attempt => attempt.confirmedToReplyOrEndOverlap.length > 0).length,
    streamsWithDeltaOverlap: attempts.filter(attempt => attempt.firstDeltaToReplyOrEndOverlap.length > 0).length,
    attempts, dependent, independentByReply, independentRead: INITIAL.filter(source => index.spans.some(span => span.end?.value?.source === source)),
    maxIndependentInOneReply: Math.max(0, ...independentByReply.map(batch => batch.uniqueSources.length)),
    declaredIndependentOverflow: independentByReply.some(batch => batch.overflowAtEight > 0),
    slow: slow.map(({ start, end }) => ({ callRef: start.callRef, startMs: start.ms, readyMs: end?.value ? end.ms : null, endMs: end?.ms ?? null })),
    slotRefills: refills, rollingQueuedRefill: refills.some(fill => fill.declaredAlreadyAtRelease) };
}

function mechanismChecks(index, timing, arm) {
  const attempts = [...index.attempts.values()];
  const react = arm === 'react';
  const faceMatched = attempts.length > 0 && attempts.every(({ send }) => {
    const { face, snapshot } = send;
    if (send.model !== WIRE_MODEL || send.maxOutputTokens !== MAX_OUTPUT_TOKENS || !face.businessTool || face.p1Note) return false;
    return react ? !face.control && snapshot === null && !face.guidance && !face.lateResults && face.queueRange === null && face.forceSerial === null
      : face.control && isDeepStrictEqual(face.queueRange, [1, SLOTS.async8]) && face.forceSerial === 'boolean'
        && face.v3Wait && snapshot?.includes('concurrency_limit="8"');
  });
  const unexpected = index.calls.filter(call => call.name !== TOOL && (react || call.name !== 'background_task'));
  const reactSteps = react ? gradeReact(index) : null;
  const reactRawDeclarations = react ? {
    repliesWithMultipleCalls: index.replies.filter(reply => (reply.rawCalls ?? reply.calls).length > 1).length,
    droppedCalls: index.replies.reduce((count, reply) => count + (reply.droppedCallCount ?? 0), 0),
  } : null;
  const stopsBeforeNextSend = react && reactSteps.length > 0 && reactSteps.every(step => step.pass);
  const waitCalls = index.calls.filter(call => call.name === 'background_task' && call.args?.action === 'wait')
    .map(call => ({ attempt: call.reply.attempt, id: call.id, mode: call.args.mode ?? null, until: call.args.until ?? null,
      targets: call.args.taskIds ?? call.args.taskId ?? null, callsInReply: call.reply.calls.length }));
  return { faceMatched, reactSteps, ...(react ? { reactRawDeclarations } : {}),
    unexpectedCalls: unexpected.map(call => ({ attempt: call.reply.attempt, id: call.id, name: call.name })), waitCalls,
    pass: faceMatched && unexpected.length === 0 && timing.toolsStillInFlight === 0 && timing.maxToolsInFlight > 0
      && (react ? stopsBeforeNextSend && timing.maxToolsInFlight === 1 && timing.sendsDuringTools === 0
        : timing.maxToolsInFlight <= SLOTS.async8) };
}

function tokenUsage(attempts) {
  return Object.fromEntries(['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning'].map(field => {
    const reporting = attempts.filter(attempt => Object.hasOwn(attempt.usage, field));
    return [field, { observed: reporting.length ? reporting.reduce((sum, attempt) => sum + attempt.usage[field], 0) : null,
      reportedAttempts: reporting.length, finalAttempts: reporting.filter(attempt => attempt.finalFields.has(field)).length }];
  }));
}

function printRow(row, secret) {
  const redact = value => {
    if (secret && typeof value === 'string') return value.replaceAll(secret, '[redacted]');
    if (Array.isArray(value)) return value.map(redact);
    if (isObject(value)) return Object.fromEntries(Object.entries(value)
      .map(([key, entry]) => [secret ? key.replaceAll(secret, '[redacted]') : key, redact(entry)]));
    return value;
  };
  console.log(JSON.stringify(secret ? redact(row) : row));
}

async function runLive(plan, records) {
  const startedAt = new Date().toISOString();
  const start = performance.now();
  const events = [];
  const trace = (kind, data) => events.push({ seq: events.length, ms: performance.now() - start, kind, ...data });
  const endpoint = process.env.SOLARIS_REAL_ENDPOINT || ENDPOINT;
  const secret = process.env.SOLARIS_REAL_KEY || 'placeholder';
  const row = { type: 'incident-arm', ...plan, startedAt, endpointOverridden: endpoint !== ENDPOINT,
    events, result: null, verification: null, failure: null, pass: false };
  let sdkResult, server, dataDir;
  try {
    const [sdk, { chatCompletions }] = await Promise.all([import('../dist/src/index.js'), import('../dist/src/llm/protocol.js')]);
    dataDir = await mkdtemp(join(tmpdir(), 'solaris-incident-'));
    const knownRefs = CHAIN.map(({ source, field }) => records[source][field]);
    const ch = channelInput(plan.arm);
    const profile = sdk.defineProfile({
      id: ch.name,
      models: { default: ch.model, maxOutputTokens: ch.sampling.maxOutputTokens },
      instructions: ch.instructions,
      tools: ch.tools,
      limits: {
        maxTurnModelCalls: ch.limits.maxModelCalls,
        maxTurnToolCalls: ch.limits.maxToolCalls,
        turnDurationMs: ch.limits.timeoutMs,
      },
      ...(ch.toolScheduling !== undefined
        ? { toolScheduling: { maxConcurrentTools: ch.limits.maxConcurrentTools } }
        : {}),
    });
    server = await sdk.createAgentServer({ dataDir, protocol: observedProtocol(chatCompletions, plan.arm, knownRefs, trace),
      providers: [{ id: 'magpie', type: 'chat-completions', baseUrl: endpoint, auth: { scheme: 'bearer', credentialRef: 'live-test' },
        outputLimitField: 'max_tokens', models: [{ id: 'glm-5.3-flash', wireModelId: WIRE_MODEL, contextTokens: CONTEXT_TOKENS, maxOutputTokens: MAX_OUTPUT_TOKENS }] }],
      resolveCredential: () => secret,
      registeredTools: [businessTool(records, sdk, events, trace)], profiles: [profile],
    });
    const session = await server.createSession({ profileId: 'incident', sessionId: randomUUID() });
    await session.submit(plan.prompt);
    await session.whenIdle();
    sdkResult = session.turns().at(-1) ?? { status: 'failed', code: 'missing-turn' };
    row.result = { status: sdkResult.status,
      ...(sdkResult.status === 'completed' ? { output: sdkResult.output } : { code: sdkResult.code ?? null }) };
  } catch (error) {
    row.failure = { phase: 'run', code: errorCode(error) };
  }
  row.elapsedMs = performance.now() - start;
  try {
    try { await server?.close(); }
    finally { if (dataDir !== undefined) await rm(dataDir, { recursive: true, force: true }); }
  } catch (error) {
    row.failure ??= { phase: 'cleanup', code: errorCode(error) };
  }
  try {
    const index = indexTrace(events);
    const attempts = [...index.attempts.values()];
    row.requests = attempts.length;
    row.sseConfirmedRequests = attempts.filter(attempt => attempt.confirmed).length;
    row.tokens = tokenUsage(attempts);
    row.scheduling = timingMetrics(index, events, performance.now() - start, SLOTS[plan.arm]);
    row.verification = { business: gradeBusiness(sdkResult, index, records), mechanism: mechanismChecks(index, row.scheduling, plan.arm) };
    row.pass = row.failure === null && row.verification.business.pass && row.verification.mechanism.pass;
  } catch (error) {
    row.failure ??= { phase: 'scoring', code: errorCode(error) };
  }
  printRow(row, process.env.SOLARIS_REAL_KEY);
  if (!row.pass) process.exitCode = 1;
}

async function selfTest() {
  const args = ['--arm', 'react', '--seed', '54001'];
  assert.equal(parseCli([...args, '--plan']).mode, 'plan');
  assert.equal(parseCli(['--self-test']).mode, 'self-test');
  for (const bad of [[], [...args, '--seed', '2'], ['--arm', 'p2', '--seed', '54001'], [...args, '--self-test']]) {
    assert.throws(() => parseCli(bad));
  }
  const records = fixture(54001);
  const react = makePlan(parseCli(args), records);
  const async8 = makePlan({ ...parseCli(args), arm: 'async8' }, records);
  assert.equal(react.fixtureHash, async8.fixtureHash);
  assert.equal(react.prompt, async8.prompt);
  assert.deepEqual(fixture(54001), records);
  assert.equal(new Set(Object.values(records).map(record => record.evidence)).size, 12);
  assert.deepEqual(INITIAL.slice().sort(), Object.keys(records).filter(source => !CHAIN.some(link => link.next === source)).sort());
  assert.equal(async8.opportunities.candidateOverflowAtEight, 1);
  assert.ok(DELAYS[SLOW] >= 14_000 && DELAYS[SLOW] <= 18_000);
  assert.deepEqual(records.config_diff.unexpectedChange, { predicate: 'region=EU AND identity=guest AND score below threshold',
    field: 'fallback.target', before: ROUTES.expected, after: ROUTES.observed, intended: ROUTES.expected, newTargetEnabled: false });
  const refs = CHAIN.map(({ source, field }) => records[source][field]);
  const modelInputs = JSON.stringify([PROMPT, INSTRUCTIONS, ARM_INSTRUCTIONS, TOOL_INPUT]);
  for (const { source, field, next } of CHAIN) {
    const ref = records[source][field];
    assert.match(ref, /^(span|rev|rb)-[0-9a-z]{5}$/);
    assert.equal(records[next].queriedRef, ref);
    assert.equal(records[source].nextSource, next);
    assert.notEqual(ref, fixture(54002)[source][field]);
    assert.ok(!modelInputs.includes(ref));
    assert.deepEqual(Object.values(records).filter(item => JSON.stringify(item).includes(ref)).map(item => item.source), [source, next]);
    assert.equal(checkRef({ source: next, ref }, indexTrace([]), records), 'incident-ref-not-delivered');
    assert.equal(checkRef({ source: next, ref: 'wrong' }, indexTrace([]), records), 'incident-ref-mismatch');
  }
  assert.equal(checkRef({ source: SLOW, ref: refs[0] }, indexTrace([]), records), 'incident-unexpected-ref');

  const answer = {
    scope: { cohort: 'EU guests', window: 'UTC 10:04–10:20', symptom: 'Checkout failures increased to 13.9%' },
    rootCause: { component: 'risk-router', change: 'New threshold policy changed the low-score fallback.' },
    mechanism: { ...ROUTES, state: 'disabled cluster', httpStatus: 503, path: 'The gateway turned the routing dependency error into a 503.' },
    ruledOut: [{ candidate: 'Payment provider timeouts', reason: 'Failing requests never reached the payment processor.' }],
    mitigation: { action: 'Reverted the risk-router config', observed: 'EU guests recovered and other cohorts stayed stable.' },
    evidence: [...CHAIN_SOURCES, 'dependency_latency'].map(source => records[source].evidence),
  };
  const events = [];
  const event = (kind, fields) => events.push({ kind, seq: events.length, ms: events.length, ...fields });
  const messages = [];
  let attempt = 0;
  const send = () => {
    event('model-send', { attempt: ++attempt, ...summaryOfSend({ model: WIRE_MODEL, maxOutputTokens: MAX_OUTPUT_TOKENS,
      messages, tools: [TOOL_INPUT] }, refs) });
    event('sse-confirmed', { attempt });
  };
  for (const source of [...CHAIN_SOURCES, 'dependency_latency']) {
    send();
    const value = records[source];
    const args = { source, ...(value.queriedRef ? { ref: value.queriedRef } : {}) };
    const call = { id: `id-${attempt}`, name: TOOL, arguments: JSON.stringify(args) };
    event('model-reply', { attempt, stop: 'tools', text: '', calls: [call] });
    event('model-end', { attempt });
    const callRef = `ref-${attempt}`;
    const host = { execution: attempt, callRef, args };
    assert.equal(checkRef(args, indexTrace(events), records), null);
    event('tool-start', host);
    event('tool-end', { ...host, value });
    messages.push({ role: 'assistant', toolCalls: [{ ...call, callRef }] },
      { role: 'tool', callId: call.id, content: JSON.stringify(value) });
  }
  send();
  const grade = (candidate, history = events) => {
    const text = JSON.stringify(candidate);
    return gradeBusiness({ status: 'completed', output: text }, indexTrace([...history,
      { kind: 'model-reply', seq: events.length, ms: events.length, attempt, stop: 'stop', text, calls: [] }]), records);
  };
  assert.equal(grade(answer).pass, true);
  const cause = { component: 'risk-router 阈值策略修订', change: 'EU 访客低分回退映射指向错误目标' };
  assert.equal(grade({ ...answer, rootCause: cause }).pass, true);
  assert.equal(grade({ ...answer, rootCause: { ...cause, component: 'payment-provider 阈值策略修订' } }).pass, false);
  assert.equal(grade({ ...answer, rootCause: { component: cause.component, change: '同期发布' } }).pass, false);
  assert.equal(grade({ ...answer, rootCause: { component: 'payment provider', change: 'timeout after the release' } }).pass, false);
  assert.equal(grade({ ...answer, mechanism: { ...answer.mechanism, expected: ROUTES.observed, observed: ROUTES.expected } }).pass, false);
  assert.equal(grade({ ...answer, evidence: answer.evidence.slice(0, -1) }).pass, false);
  assert.equal(grade({ ...answer, evidence: [...answer.evidence, records[SLOW].evidence] }).pass, false);
  assert.equal(grade(answer, events.filter(item => item.kind !== 'sse-confirmed' || item.attempt !== 2)).dependencies[0].pass, false);
  const normalIndex = indexTrace(events);
  assert.ok(gradeReact(normalIndex).every(step => step.pass));
  const lastSend = events.findLast(item => item.kind === 'model-send');
  const unpaired = { ...lastSend, messages: lastSend.messages.map((message, i) => i === lastSend.messages.length - 1
    ? { ...message, callId: 'wrong-id' } : message) };
  assert.equal(gradeReact(indexTrace(events.map(item => item === lastSend ? unpaired : item))).at(-1).pass, false);

  const producer = normalIndex.spans[0];
  const { callRef } = producer.start;
  const entry = { call_ref: callRef, content: JSON.stringify(records.error_sample) };
  const outbound = results => [{ role: 'user', content: JSON.stringify({ type: 'tool_scheduling_results', results }) }];
  const deliveredVia = messages => deliveryOf({ send: { seq: 20 }, confirmed: { seq: 21 }, deliveries: deliveredBodies(messages, toolBatches(messages)) },
    records.error_sample, [producer])?.via;
  assert.equal(deliveredVia(outbound([entry])), 'late-result');
  assert.equal(deliveredVia(outbound([{ ...entry, call_ref: 'other' }])), undefined);
  assert.equal(deliveredVia(outbound([{ ...entry, is_error: true }])), undefined);
  const wait = { result: { call_ref: callRef, content: entry.content } };
  assert.equal(deliveredVia(outbound([{ call_ref: callRef, result_in: 'wait-ref' }, { call_ref: 'wait-ref', content: JSON.stringify(wait) }])), 'late-wait-carrier');
  assert.equal(deliveredVia([
    { role: 'assistant', toolCalls: [{ id: 'wait-id', name: 'background_task', arguments: '{"action":"wait"}' }] },
    { role: 'tool', callId: 'wait-id', content: JSON.stringify(wait) },
  ]), 'wait-receipt');
  assert.equal(mechanismChecks(normalIndex, timingMetrics(normalIndex, events, events.length, 1), 'react').pass, true);

  const delta = { type: 'delta', kind: 'reasoning', text: 'Checking scope' };
  const toolCalls = ['impact', 'error_sample', 'release_log'].map(source => ({
    id: `raw-${source}`, name: TOOL, arguments: JSON.stringify({ source }),
  }));
  const result = { type: 'result', stop: 'tools', text: '', toolCalls,
    blocks: [{ type: 'reasoning', text: delta.text }], usage: { output: 9 }, finalFields: ['output'] };
  const adapter = { async *stream(request) { request.onTransportConfirmed(); yield delta; yield result; } };
  for (const arm of ['react', 'async8']) {
    const observed = [];
    const trace = (kind, fields) => observed.push({ kind, seq: observed.length, ms: observed.length, ...fields });
    const protocol = observedProtocol(adapter, arm, refs, trace);
    const stream = await Array.fromAsync(protocol.stream({ payload: { messages: [], tools: [TOOL_INPUT] } }));
    const reply = observed.find(item => item.kind === 'model-reply');
    assert.equal(stream[0], delta);
    if (arm === 'react') {
      assert.deepEqual(stream[1], { ...result, toolCalls: toolCalls.slice(0, 1) });
      assert.deepEqual(reply.rawCalls, toolCalls);
      assert.deepEqual(reply.calls, toolCalls.slice(0, 1));
      assert.equal(reply.droppedCallCount, 2);
      const index = indexTrace(observed);
      assert.equal(index.calls.length, 1);
      const timing = timingMetrics(index, observed, observed.length, 1);
      assert.equal(timing.maxIndependentInOneReply, 3);
      assert.deepEqual(mechanismChecks(index, timing, arm).reactRawDeclarations, { repliesWithMultipleCalls: 1, droppedCalls: 2 });
    } else {
      assert.equal(stream[1], result);
      assert.deepEqual(reply.calls, toolCalls);
      assert.equal(Object.hasOwn(reply, 'rawCalls'), false);
    }
  }
  assert.equal(result.toolCalls.length, 3);
  console.log('Offline checks passed (CLI, paired fixture, evidence delivery and scoring, ReAct pairing and raw-call audit).');
}

let cli;
try { cli = parseCli(process.argv.slice(2)); }
catch (error) {
  console.error(`${error.message} Use --help for valid options.`);
  process.exitCode = 2;
}
if (cli?.mode === 'help') console.log(HELP);
if (cli?.mode === 'self-test') await selfTest();
if (cli?.mode === 'plan' || cli?.mode === 'live') {
  const records = fixture(cli.seed);
  const plan = makePlan(cli, records);
  if (cli.mode === 'plan') console.log(JSON.stringify({ type: 'incident-plan', ...plan, records }));
  else await runLive(plan, records);
}
