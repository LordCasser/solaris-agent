/**
 * Multi-topology tool scheduling benchmark (react vs batch vs async8 vs
 * async8-overlap) across four theoretical scheduling topologies plus a
 * de-checklisted realistic production investigation, supporting deterministic
 * SDK simulations and live Chat Completions runs.
 *
 * async8 is the control tier (`toolScheduling: {}`) and async8-overlap is the
 * overlap tier (`toolScheduling: { mode: 'overlap' }`). Projection version 5
 * injects no dynamic `<tasks>` notice on a clean round. The fixed-input metric
 * is the SDK estimator applied to the first payload, the static input tax. The
 * prose tax decomposes that first payload into exactly the repeated scheduling
 * text (static guidance prefix, per-tool queue/serial field descriptions,
 * dynamic `<tasks>` notices) and checks the reduction against a v4
 * counterfactual: >= 50% for the control tier, >= 75% for the overlap tier.
 */
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual, parseArgs } from 'node:util';

const DEFAULT_ENDPOINT = 'http://127.0.0.1:3425/v1';
const DEFAULT_MODEL = 'zcode/GLM-5.3-Flash';
const DEFAULT_SEED = 61001;
const PROVIDER_ID = 'magpie';
const INTERNAL_MODEL_ID = 'benchmark-model';
const CHANNEL_MODEL = `${PROVIDER_ID}/${INTERNAL_MODEL_ID}`;
const CONTEXT_TOKENS = 65536;
const MAX_OUTPUT_TOKENS = 8192;
const LIMITS = { maxModelCalls: 36, maxToolCalls: 40, timeoutMs: 720_000 };
const ARMS = ['react', 'batch', 'async8', 'async8-overlap'];
const SLOTS = { react: 1, batch: 8, async8: 8, 'async8-overlap': 8 };
const SCENARIOS = ['serial', 'wide-equal', 'heterogeneous', 'error-grace', 'all-slow', 'investigation'];
const NOTICE_KINDS = ['snapshot', 'active', 'settled', 'other'];
const REACT_INSTRUCTION = '每条回复最多声明一个工具调用，收到实际结果后再决定下一步。';

function isAsyncArm(arm) {
  return arm === 'async8' || arm === 'async8-overlap';
}

function schedulingMode(arm) {
  if (arm === 'async8') return 'control';
  if (arm === 'async8-overlap') return 'overlap';
  return null;
}

const HELP = `Usage (from typescript/, Node.js >= 24):
  node scripts/probe-scheduling-benchmark.mjs --help
  node scripts/probe-scheduling-benchmark.mjs --self-test
  node scripts/probe-scheduling-benchmark.mjs --mode simulated [--scenario all|serial|wide-equal|heterogeneous|error-grace|all-slow|investigation] [--seed 61001]
  node scripts/probe-scheduling-benchmark.mjs --mode live --scenario <serial|wide-equal|heterogeneous|error-grace|all-slow|investigation> --arm <react|batch|async8|async8-overlap> --seed <uint32> [--model zcode/GLM-5.3-Flash] [--endpoint http://127.0.0.1:3425/v1]

Notes:
  - Imports built SDK from ../dist/src/index.js and ../dist/src/llm/protocol.js (run npm run build first).
  - Live mode uses --endpoint, else SOLARIS_REAL_ENDPOINT, else ${DEFAULT_ENDPOINT}, and optional SOLARIS_REAL_KEY.
  - Outputs one JSONL row per run, plus a final summary JSONL row in simulated mode.
`;

// ---------------------------------------------------------------------------
// Generic Utilities
// ---------------------------------------------------------------------------

function digest(value) {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex');
}

function shortCode(seed, name, prefix) {
  const suffix = (parseInt(digest([seed, name]).slice(0, 8), 16) % (36 ** 5)).toString(36).padStart(5, '0');
  return `${prefix}-${suffix}`;
}

function readJson(text) {
  if (typeof text !== 'string') return null;
  try { return JSON.parse(text); } catch { return null; }
}

function isObject(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function errorCode(error) {
  return String(error?.code ?? error?.name ?? 'unknown-error');
}

function rawCall({ id, name, arguments: args, callRef }) {
  return { id, name, arguments: args, ...(callRef === undefined ? {} : { callRef }) };
}

function parseConclusion(output) {
  if (isObject(output)) return { value: output, format: 'object' };
  if (typeof output !== 'string') return { value: null, format: null };
  const direct = readJson(output.trim());
  if (isObject(direct)) return { value: direct, format: 'json' };
  const fences = [...output.matchAll(/```(?:json)?\s*([\s\S]*?)\s*```/gi)];
  const fenced = fences.length >= 1 ? readJson(fences.at(-1)[1].trim()) : null;
  if (isObject(fenced)) return { value: fenced, format: 'json-fence' };
  const start = output.indexOf('{');
  const end = output.lastIndexOf('}');
  if (start !== -1 && end > start) {
    const sliced = readJson(output.slice(start, end + 1));
    if (isObject(sliced)) return { value: sliced, format: 'json-substring' };
  }
  return { value: null, format: null };
}

function roundMs(value) {
  return Math.round(value * 100) / 100;
}

function redactSecret(value, secret) {
  if (!secret) return value;
  if (typeof value === 'string') return value.replaceAll(secret, '[redacted]');
  if (Array.isArray(value)) return value.map(item => redactSecret(item, secret));
  if (isObject(value)) {
    return Object.fromEntries(
      Object.entries(value).map(([key, entry]) => [key.replaceAll(secret, '[redacted]'), redactSecret(entry, secret)]),
    );
  }
  return value;
}

function printJson(row, secret) {
  console.log(JSON.stringify(redactSecret(row, secret)));
}

function parseUint32(raw, flagName) {
  if (!/^(0|[1-9]\d*)$/.test(raw ?? '') || Number(raw) > 0xffffffff) {
    throw new Error(`${flagName} must be an unsigned 32-bit integer.`);
  }
  return Number(raw);
}

// ---------------------------------------------------------------------------
// CLI Parsing
// ---------------------------------------------------------------------------

function parseCli(args) {
  const { values, tokens } = parseArgs({
    args,
    tokens: true,
    options: {
      help: { type: 'boolean' },
      'self-test': { type: 'boolean' },
      mode: { type: 'string' },
      scenario: { type: 'string' },
      arm: { type: 'string' },
      seed: { type: 'string' },
      model: { type: 'string' },
      endpoint: { type: 'string' },
    },
  });
  const optTokens = tokens.filter(token => token.kind === 'option');
  if (new Set(optTokens.map(token => token.name)).size !== optTokens.length) {
    throw new Error('Pass each option once.');
  }
  if (tokens.some(token => token.kind === 'positional')) {
    throw new Error('Unexpected positional argument.');
  }
  if (values.help || values['self-test']) {
    if (optTokens.length !== 1) throw new Error('Use --help or --self-test on its own.');
    return { action: values.help ? 'help' : 'self-test' };
  }
  if (values.mode !== 'simulated' && values.mode !== 'live') {
    throw new Error('--mode must be simulated or live.');
  }
  if (values.mode === 'simulated') {
    if (values.arm !== undefined) throw new Error('--arm is only valid with --mode live.');
    if (values.model !== undefined || values.endpoint !== undefined) {
      throw new Error('--model and --endpoint are only valid with --mode live.');
    }
    const scenario = values.scenario ?? 'all';
    if (scenario !== 'all' && !SCENARIOS.includes(scenario)) {
      throw new Error(`--scenario must be all or one of: ${SCENARIOS.join(', ')}.`);
    }
    const seed = values.seed === undefined ? DEFAULT_SEED : parseUint32(values.seed, '--seed');
    return { action: 'simulated', mode: 'simulated', scenario, seed };
  }
  const scenario = values.scenario;
  if (!SCENARIOS.includes(scenario)) {
    throw new Error(`--scenario in live mode must be one of: ${SCENARIOS.join(', ')}.`);
  }
  if (!ARMS.includes(values.arm)) {
    throw new Error(`--arm must be one of: ${ARMS.join(', ')}.`);
  }
  const seed = parseUint32(values.seed, '--seed');
  const model = values.model ?? DEFAULT_MODEL;
  const endpoint = values.endpoint ?? process.env.SOLARIS_REAL_ENDPOINT ?? DEFAULT_ENDPOINT;
  return { action: 'live', mode: 'live', scenario, arm: values.arm, seed, model, endpoint };
}

// ---------------------------------------------------------------------------
// Trace, Delivery & Ref Disclosure Indexing
// ---------------------------------------------------------------------------

function toolBatches(messages) {
  const batches = [];
  let current;
  for (const message of messages) {
    if (message.role === 'assistant' && message.toolCalls?.length) {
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

function isAckBody(body) {
  if (!isObject(body) || (body.status !== 'running' && body.status !== 'queued')) return false;
  return body.taskId !== undefined || Object.keys(body).length === 1;
}

function intervalUnionMs(intervals) {
  const valid = intervals.filter(([start, end]) => Number.isFinite(start) && Number.isFinite(end) && end > start);
  if (valid.length === 0) return 0;
  valid.sort((a, b) => a[0] - b[0]);
  let total = 0;
  let [curStart, curEnd] = valid[0];
  for (let i = 1; i < valid.length; i += 1) {
    const [start, end] = valid[i];
    if (start <= curEnd) curEnd = Math.max(curEnd, end);
    else {
      total += curEnd - curStart;
      curStart = start;
      curEnd = end;
    }
  }
  return total + (curEnd - curStart);
}

function intervalOverlapMs(left, right) {
  const events = [];
  for (const [start, end] of left) {
    if (Number.isFinite(start) && Number.isFinite(end) && end > start) {
      events.push([start, 1, 0], [end, -1, 0]);
    }
  }
  for (const [start, end] of right) {
    if (Number.isFinite(start) && Number.isFinite(end) && end > start) {
      events.push([start, 0, 1], [end, 0, -1]);
    }
  }
  if (events.length === 0) return 0;
  events.sort((a, b) => a[0] - b[0]);
  let total = 0;
  let leftActive = 0;
  let rightActive = 0;
  let prev = events[0][0];
  for (const [at, dLeft, dRight] of events) {
    if (at > prev && leftActive > 0 && rightActive > 0) total += at - prev;
    leftActive += dLeft;
    rightActive += dRight;
    prev = at;
  }
  return total;
}

/** Extract all delivered tool result JSON bodies from receipts, wait receipts, and late results. */
function deliveredBodies(messages, batches, businessToolNames) {
  const deliveries = [];
  const add = (content, marker) => {
    const body = readJson(content);
    if (isObject(body) && typeof body.evidence === 'string' && !isAckBody(body)) {
      deliveries.push({ body, ...marker });
    }
  };
  for (const { calls, receipts } of batches) {
    for (const receipt of receipts) {
      const call = calls.find(candidate => candidate.id === receipt.callId);
      if (call && businessToolNames.has(call.name)) {
        add(receipt.content, { via: 'tool-receipt', callRef: call.callRef, callId: call.id, tool: call.name, args: readJson(call.arguments) });
      }
      if (call?.name === 'background_task' && readJson(call.arguments)?.action === 'wait') {
        const result = readJson(receipt.content)?.result;
        if (typeof result?.call_ref === 'string') {
          add(result.content, { via: 'wait-receipt', callRef: result.call_ref, callId: call.id });
        }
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
        if (carried?.call_ref === entry.call_ref) {
          add(carried.content, { via: 'late-wait-carrier', callRef: entry.call_ref });
        }
      } else {
        add(entry.content, { via: 'late-result', callRef: entry.call_ref, callId: entry.call_id });
      }
    }
  }
  return deliveries;
}

function indexTrace(events, businessToolNames) {
  const attempts = new Map();
  const executions = new Map();
  const replies = [];
  const callRefToAttempt = new Map();

  for (const event of events) {
    const attempt = attempts.get(event.attempt);
    switch (event.kind) {
      case 'model-send': {
        const batches = toolBatches(event.messages);
        for (const batch of batches) {
          for (const call of batch.calls) {
            if (call.callRef && !callRefToAttempt.has(call.callRef)) {
              const decl = replies.find(reply => reply.calls.some(c => c.id === call.id && c.name === call.name));
              if (decl) callRefToAttempt.set(call.callRef, decl.attempt);
            }
          }
        }
        attempts.set(event.attempt, {
          send: event,
          batches,
          deliveries: deliveredBodies(event.messages, batches, businessToolNames),
          usage: {},
          finalFields: new Set(),
        });
        break;
      }
      case 'sse-confirmed':
        attempt.confirmed = event;
        break;
      case 'model-first-delta':
        attempt.firstDelta = event;
        break;
      case 'model-reply':
        attempt.reply = event;
        replies.push(event);
        break;
      case 'model-end':
        attempt.end = event;
        break;
      case 'model-usage':
        Object.assign(attempt.usage, event.usage);
        for (const field of event.finalFields ?? []) attempt.finalFields.add(field);
        break;
      case 'tool-start':
        executions.set(event.execution, { start: event });
        break;
      case 'tool-end':
        executions.get(event.execution).end = event;
        break;
    }
  }

  const calls = replies.flatMap(reply => reply.calls.map(call => ({ ...call, args: readJson(call.arguments), reply })));
  const spans = [...executions.values()].map(span => {
    let declaredAttempt = callRefToAttempt.get(span.start.callRef);
    if (declaredAttempt === undefined) {
      const candidate = calls.findLast(
        call => call.name === span.start.tool
          && call.reply.seq < span.start.seq
          && isDeepStrictEqual(call.args, span.start.args),
      );
      declaredAttempt = candidate?.reply.attempt ?? null;
    }
    return { ...span, declaredAttempt };
  });

  return { attempts, replies, calls, spans };
}

function deliveryOf(attempt, record, spans) {
  if (!attempt.confirmed) return null;
  for (const { body, via, callRef, callId } of attempt.deliveries) {
    if (!isDeepStrictEqual(body, record)) continue;
    const producer = spans.find(
      ({ start, end }) => end?.seq < attempt.send.seq
        && isDeepStrictEqual(end.value, record)
        && (callRef === undefined || start.callRef === callRef),
    );
    if (producer) {
      return {
        attempt: attempt.send.attempt,
        sendSeq: attempt.send.seq,
        sendMs: attempt.send.ms,
        confirmedSeq: attempt.confirmed.seq,
        confirmedMs: attempt.confirmed.ms,
        via,
        callRef: producer.start.callRef,
        callId: callId ?? null,
        readyMs: producer.end.ms,
      };
    }
  }
  return null;
}

function precedingDisclosure(index, producerRecord, refValue, declaration) {
  const decision = index.attempts.get(declaration.reply.attempt);
  if (!decision?.confirmed || decision.confirmed.seq >= declaration.reply.seq) return null;
  const appearances = [...index.attempts.values()].filter(
    attempt => attempt.confirmed?.seq < declaration.reply.seq
      && attempt.send.refsMentioned.includes(refValue),
  );
  const first = appearances[0];
  if (!first || first.send.seq > decision.send.seq) return null;
  return deliveryOf(first, producerRecord, index.spans);
}

function checkStrictRef(toolName, args, index, records, dependencies, keyOf) {
  const key = keyOf(args);
  const dep = dependencies.find(item => item.consumerTool === toolName && item.consumerKey === key);
  if (!dep) {
    if (args.ref !== undefined && args.ref !== '') return 'invalid-ref';
    return null;
  }
  const supplied = args[dep.consumerRefField];
  const producer = records[dep.producerKey];
  const expected = producer[dep.producerField];
  if (supplied !== expected) return 'invalid-ref';
  const declaration = index.calls.find(
    call => call.name === toolName
      && keyOf(call.args ?? {}) === key
      && call.args?.[dep.consumerRefField] === expected,
  );
  if (!declaration) return 'invalid-ref';
  return precedingDisclosure(index, producer, expected, declaration) ? null : 'invalid-ref';
}

function summaryOfSend(payload, businessToolNames, knownRefs, mode = null, limit = 1) {
  const systems = payload.messages.filter(message => message.role === 'system');
  const businessTools = (payload.tools ?? []).filter(tool => businessToolNames.has(tool.name));
  const queueRanges = businessTools.map(tool => {
    const props = tool.parameters?.properties ?? {};
    return Object.hasOwn(props, 'queue_id') ? [props.queue_id.minimum ?? null, props.queue_id.maximum ?? null] : null;
  });
  const forceSerialTypes = businessTools.map(tool => {
    const props = tool.parameters?.properties ?? {};
    return Object.hasOwn(props, 'force_serial') ? props.force_serial.type ?? 'present' : null;
  });
  const snapshot = systems.findLast(({ content }) => content.startsWith('<tasks view="snapshot"'))?.content ?? null;
  const noticeKinds = systems.flatMap(({ content }) => {
    if (typeof content !== 'string' || !content.startsWith('<tasks ')) return [];
    return [/^<tasks view="(snapshot|active|settled)"/u.exec(content)?.[1] ?? 'other'];
  });
  const messages = payload.messages.flatMap(message => {
    const { role, content } = message;
    if (role === 'assistant' && message.toolCalls?.length) return [{ role, toolCalls: message.toolCalls.map(rawCall) }];
    if (role === 'tool') return [{ role, callId: message.callId, content }];
    if (role === 'user' && readJson(content)?.type === 'tool_scheduling_results') return [{ role, content }];
    return [];
  });
  const messageText = JSON.stringify(payload.messages);
  const lateResultRefs = [];
  for (const message of messages) {
    if (message.role !== 'user') continue;
    const parsed = readJson(message.content);
    if (parsed?.type === 'tool_scheduling_results' && Array.isArray(parsed.results)) {
      for (const entry of parsed.results) {
        if (typeof entry?.call_ref === 'string') lateResultRefs.push(entry.call_ref);
      }
    }
  }
  return {
    model: payload.model,
    maxOutputTokens: payload.maxOutputTokens,
    snapshot,
    noticeKinds,
    messages,
    lateResultRefs,
    refsMentioned: knownRefs.filter(ref => messageText.includes(ref)),
    face: {
      businessToolCount: businessTools.length,
      expectedBusinessToolCount: businessToolNames.size,
      control: payload.tools?.some(tool => tool.name === 'background_task') ?? false,
      queueRanges,
      forceSerialTypes,
      // Exact v5 check: on an active tier the first system message must end
      // with this tier's rendered guidance (requires loadSdk()).
      staticPrefix: mode !== null && typeof systems[0]?.content === 'string'
        && systems[0].content.endsWith(cachedSdk.schedulingGuidance(limit, mode)),
      lateResults: lateResultRefs.length > 0,
    },
  };
}

// ---------------------------------------------------------------------------
// Fixed Scheduling-Prose Tax (v5 vs v4 counterfactual)
// ---------------------------------------------------------------------------

/** Input-token reduction targets of the scheduling-prose change, per tier. */
const PROSE_REDUCTION_BOUNDS = { control: 0.50, overlap: 0.75 };

/** Exact pre-change per-tool field descriptions. The source no longer carries
    them, so the v4 counterfactual freezes the removed wording here. */
const V4_QUEUE_ID_DESCRIPTION = limit =>
  `Optional. Queue number 1..${limit}. Calls that share a queue run one at a time in the order they were accepted. Omit it and the scheduler starts the call on a free queue.`;
const V4_FORCE_SERIAL_DESCRIPTION = 'Optional, default false. true makes this call run alone once earlier work has drained; later calls wait until a model request carrying this call\'s result has been sent.';

/** Fixed scheduling-prose tax of one first payload, in estimator tokens (bytes/3, ceiled).

    Measures exactly the text the v5 change removed or made conditional: the
    static guidance prefix, the `queue_id`/`force_serial` entries `control`
    repeats on every object schema, and dynamic `<tasks>` notices. The control
    tool's own functional schema and the business tools' own definitions are
    not repeated prose and stay out of the sum. Requires loadSdk(). */
function proseComposition(payload, limit, mode) {
  const staticPrefixTokens = Math.ceil(Buffer.byteLength(cachedSdk.schedulingGuidance(limit, mode), 'utf8') / 3);
  let labelBytes = 0;
  if (mode !== 'overlap') {
    for (const tool of payload.tools ?? []) {
      const properties = isObject(tool.parameters) && tool.parameters.type === 'object' ? tool.parameters.properties : null;
      if (!isObject(properties)) continue;
      for (const field of ['queue_id', 'force_serial']) {
        if (Object.hasOwn(properties, field)) labelBytes += Buffer.byteLength(JSON.stringify({ [field]: properties[field] }), 'utf8');
      }
    }
  }
  let noticeBytes = 0;
  for (const message of payload.messages) {
    if (message.role === 'system' && typeof message.content === 'string' && message.content.startsWith('<tasks ')) {
      noticeBytes += Buffer.byteLength(message.content, 'utf8');
    }
  }
  const labelTokens = Math.ceil(labelBytes / 3);
  const noticeTokens = Math.ceil(noticeBytes / 3);
  return { staticPrefixTokens, labelTokens, noticeTokens, totalTokens: staticPrefixTokens + labelTokens + noticeTokens };
}

/** Serialized byte delta of swapping one tool's scheduling entries for the v4 wordings.

    Mirrors the v4 projection's entry shape. A tool whose root is not an
    object never carried the pair and contributes nothing. */
function v4ToolLabelDelta(tool, limit) {
  const parameters = tool.parameters;
  if (!isObject(parameters) || parameters.type !== 'object') return 0;
  const properties = parameters.properties;
  if (properties !== undefined && !isObject(properties)) return 0;
  const withLegacyEntries = {
    ...tool,
    parameters: {
      ...parameters,
      properties: {
        ...properties,
        queue_id: { type: 'integer', minimum: 1, maximum: limit, description: V4_QUEUE_ID_DESCRIPTION(limit) },
        force_serial: { type: 'boolean', description: V4_FORCE_SERIAL_DESCRIPTION },
      },
    },
  };
  return Buffer.byteLength(JSON.stringify(withLegacyEntries), 'utf8') - Buffer.byteLength(JSON.stringify(tool), 'utf8');
}

/** The v4 counterfactual for one first payload: the prose this session would pay under the removed P2 text.

    The static prefix and the unconditional empty `<tasks>` snapshot are
    measured from the still-executable v4 projection path, not hardcoded.
    Requires loadSdk(). */
function v4ProseComposition(payload, limit) {
  const { buildScheduleProjection, schedulingMessages } = cachedSdk;
  const projection = buildScheduleProjection(limit, [], new Set());
  const legacy = schedulingMessages([{ role: 'system', content: '' }, { role: 'user', content: '' }], projection, []);
  const staticPrefixTokens = Math.ceil(Buffer.byteLength(legacy[0].content.slice('\n\n'.length), 'utf8') / 3);
  const noticeTokens = Math.ceil(Buffer.byteLength(legacy.at(-1).content, 'utf8') / 3);
  const labelTokens = Math.ceil((payload.tools ?? []).reduce((sum, tool) => sum + v4ToolLabelDelta(tool, limit), 0) / 3);
  return { staticPrefixTokens, labelTokens, noticeTokens, totalTokens: staticPrefixTokens + labelTokens + noticeTokens };
}

/** v5 prose tax versus its v4 counterfactual, with the tier's reduction fraction. */
function proseDecomposition(payload, limit, mode) {
  const v5 = proseComposition(payload, limit, mode);
  const v4 = v4ProseComposition(payload, limit);
  return { v5, v4, reductionPct: { [mode]: (v4.totalTokens - v5.totalTokens) / v4.totalTokens } };
}

function proseReductionBoundMet(mode, prose) {
  if (mode === null) return true;
  if (prose === null) return false;
  return (mode === 'control' ? prose.reductionPct.control : prose.reductionPct.overlap) >= PROSE_REDUCTION_BOUNDS[mode];
}

// ---------------------------------------------------------------------------
// Observed Protocol Wrapper (Live & Simulated)
// ---------------------------------------------------------------------------

function observedProtocol(adapter, arm, businessToolNames, knownRefs, trace, estimateInputTokens) {
  let attempt = 0;
  const tier = schedulingMode(arm);
  const slots = SLOTS[arm];
  return {
    async *stream(request, signal) {
      const id = ++attempt;
      const summary = summaryOfSend(request.payload, businessToolNames, knownRefs, tier, slots);
      if (id === 1) {
        if (typeof estimateInputTokens === 'function') {
          summary.fixedInputTokens = estimateInputTokens(request.payload);
        }
        if (tier !== null) summary.prose = proseDecomposition(request.payload, slots, tier);
      }
      trace('model-send', { attempt: id, ...summary });
      let firstDelta = true;
      try {
        for await (const event of adapter.stream({
          ...request,
          onTransportConfirmed() {
            trace('sse-confirmed', { attempt: id });
            request.onTransportConfirmed?.();
          },
        }, signal)) {
          if (event.type === 'delta' && firstDelta) {
            firstDelta = false;
            trace('model-first-delta', { attempt: id, deltaKind: event.kind });
          }
          if (event.type === 'usage' || (event.type === 'result' && event.usage)) {
            trace('model-usage', { attempt: id, usage: event.usage, finalFields: event.finalFields ?? [] });
          }
          if (event.type === 'result') {
            const rawCalls = (event.toolCalls ?? []).map(rawCall);
            const singleAction = arm === 'react';
            const droppedCallCount = singleAction && event.stop === 'tools' ? Math.max(0, rawCalls.length - 1) : 0;
            const effective = droppedCallCount > 0 ? { ...event, toolCalls: event.toolCalls.slice(0, 1) } : event;
            trace('model-reply', {
              attempt: id,
              stop: event.stop,
              text: event.text,
              calls: droppedCallCount > 0 ? rawCalls.slice(0, 1) : rawCalls,
              ...(singleAction ? { rawCalls, droppedCallCount } : {}),
            });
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
    },
  };
}

// ---------------------------------------------------------------------------
// Shared Evidence & Dependency Grading Helpers
// ---------------------------------------------------------------------------

function collectDeliveries(index, records, answerSeq) {
  return Object.fromEntries(
    Object.entries(records).map(([key, body]) => [
      key,
      [...index.attempts.values()]
        .filter(attempt => attempt.confirmed && attempt.confirmed.seq < answerSeq)
        .map(attempt => deliveryOf(attempt, body, index.spans))
        .find(Boolean) ?? null,
    ]),
  );
}

function gradeDependencies(index, records, dependencies, deliveries, toolMap) {
  return dependencies.map(dep => {
    const producer = records[dep.producerKey];
    const expectedRef = producer[dep.producerField];
    const tool = toolMap.get(dep.consumerTool);
    const declarations = index.calls.filter(
      call => call.name === dep.consumerTool && tool.keyOf(call.args ?? {}) === dep.consumerKey,
    );
    const uses = declarations.map(declaration => {
      const supplied = declaration.args?.[dep.consumerRefField] ?? null;
      const exact = supplied === expectedRef;
      const disclosure = exact ? precedingDisclosure(index, producer, expectedRef, declaration) : null;
      return { attempt: declaration.reply.attempt, id: declaration.id, ref: supplied, exact, disclosure };
    });
    const completed = Boolean(deliveries[dep.consumerKey] && uses.some(use => use.disclosure !== null));
    return {
      ...dep,
      expectedRef,
      completed,
      pass: completed && uses.every(use => use.exact && use.disclosure !== null),
    };
  });
}

/** Cross-scenario overlap tier: no control tool, no queue schema, smaller static input than control. */
function overlapTierAssertion(runs) {
  const overlap = runs['async8-overlap'];
  const control = runs.async8;
  return {
    name: 'overlap_lighter_than_control',
    pass: overlap.controlTool === false
      && overlap.queueFields === false
      && overlap.fixedInputTokens < control.fixedInputTokens,
    detail: `controlTool=${overlap.controlTool}, queueFields=${overlap.queueFields}, fixedInputTokens overlap=${overlap.fixedInputTokens} control=${control.fixedInputTokens}`,
  };
}

function gradeEvidenceList(cited, records, deliveries, requiredKeys) {
  const byEvidence = new Map(Object.entries(records).map(([key, rec]) => [rec.evidence, key]));
  const isArray = Array.isArray(cited) && cited.length > 0 && cited.every(item => typeof item === 'string');
  const uniqueCited = isArray ? [...new Set(cited)] : [];
  const fabricatedOrUnread = uniqueCited.filter(code => {
    const key = byEvidence.get(code);
    return !key || !deliveries[key];
  });
  const missingRequired = requiredKeys.filter(key => !uniqueCited.includes(records[key].evidence));
  return {
    evidenceFromRead: isArray && fabricatedOrUnread.length === 0,
    requiredCited: missingRequired.length === 0,
    fabricatedOrUnread,
    missingRequired,
  };
}

// ---------------------------------------------------------------------------
// Scenario Definitions
// ---------------------------------------------------------------------------

function buildSerialScenario(seed) {
  const ref1 = shortCode(seed, 'serial:ref1', 's1');
  const ref2 = shortCode(seed, 'serial:ref2', 's2');
  const ref3 = shortCode(seed, 'serial:ref3', 's3');
  const finalCode = shortCode(seed, 'serial:final', 'fin');
  const records = {
    stage1: { stage: 'stage1', nextStage: 'stage2', ref: ref1, evidence: shortCode(seed, 'serial:ev1', 'ev1') },
    stage2: { stage: 'stage2', queriedRef: ref1, nextStage: 'stage3', ref: ref2, evidence: shortCode(seed, 'serial:ev2', 'ev2') },
    stage3: { stage: 'stage3', queriedRef: ref2, nextStage: 'stage4', ref: ref3, evidence: shortCode(seed, 'serial:ev3', 'ev3') },
    stage4: { stage: 'stage4', queriedRef: ref3, finalCode, evidence: shortCode(seed, 'serial:ev4', 'ev4') },
  };
  const dependencies = [
    { producerKey: 'stage1', producerField: 'ref', consumerTool: 'lookup_chain', consumerKey: 'stage2', consumerRefField: 'ref' },
    { producerKey: 'stage2', producerField: 'ref', consumerTool: 'lookup_chain', consumerKey: 'stage3', consumerRefField: 'ref' },
    { producerKey: 'stage3', producerField: 'ref', consumerTool: 'lookup_chain', consumerKey: 'stage4', consumerRefField: 'ref' },
  ];
  const delays = { stage1: 260, stage2: 260, stage3: 260, stage4: 260 };
  const tools = [{
    name: 'lookup_chain',
    description: '按严格依赖链查询单个阶段记录。stage1 无需 ref；stage2..stage4 必须原样传入上一阶段返回的 ref。',
    parameters: {
      type: 'object',
      properties: {
        stage: { type: 'string', enum: ['stage1', 'stage2', 'stage3', 'stage4'] },
        ref: { type: 'string' },
      },
      required: ['stage'],
      additionalProperties: false,
    },
    delayMs: args => delays[args.stage],
    keyOf: args => args.stage,
    labelOf: args => args.stage,
    executeBody: args => records[args.stage],
  }];
  return {
    name: 'serial',
    llmLatencyMs: 120,
    baseInstructions: '你负责按依赖链逐步核验数据。只根据工具实际返回的引用推进下一步，不要猜测任何参数或短码。',
    prompt: '请使用 lookup_chain 从 stage1 开始依次查询 stage1 -> stage2 -> stage3 -> stage4（stage2..stage4 必须原样传入上一步返回的 ref），全部完成后仅输出一个 JSON 对象：{"finalCode":"","chainRefs":["","",""],"evidence":["","","",""]}，其中 chainRefs 按顺序填入 stage1..stage3 返回的 3 个 ref，evidence 填入 4 个阶段实际返回的 evidence 短码。',
    fixture: { records, finalCode, chainRefs: [ref1, ref2, ref3], delays },
    tools,
    knownRefs: [ref1, ref2, ref3],
    dependencies,
    simulateTurn(state) {
      const { deliveredByKey } = state;
      if (deliveredByKey.has('stage4')) {
        return {
          text: JSON.stringify({
            finalCode: deliveredByKey.get('stage4').finalCode,
            chainRefs: [
              deliveredByKey.get('stage1').ref,
              deliveredByKey.get('stage2').ref,
              deliveredByKey.get('stage3').ref,
            ],
            evidence: ['stage1', 'stage2', 'stage3', 'stage4'].map(k => deliveredByKey.get(k).evidence),
          }),
        };
      }
      if (deliveredByKey.has('stage3')) {
        return { calls: [{ name: 'lookup_chain', args: { stage: 'stage4', ref: deliveredByKey.get('stage3').ref } }] };
      }
      if (deliveredByKey.has('stage2')) {
        return { calls: [{ name: 'lookup_chain', args: { stage: 'stage3', ref: deliveredByKey.get('stage2').ref } }] };
      }
      if (deliveredByKey.has('stage1')) {
        return { calls: [{ name: 'lookup_chain', args: { stage: 'stage2', ref: deliveredByKey.get('stage1').ref } }] };
      }
      return { calls: [{ name: 'lookup_chain', args: { stage: 'stage1' } }] };
    },
    grade(result, index, fixture, _arm, toolMap) {
      const failures = [];
      const answerReply = index.replies.findLast(reply => reply.stop === 'stop' && reply.text === result?.output);
      const answerAttempt = index.attempts.get(answerReply?.attempt);
      const completed = result?.status === 'completed' && Boolean(answerAttempt?.confirmed);
      if (!completed) failures.push(`session not completed (status=${result?.status ?? 'none'})`);
      const deliveries = collectDeliveries(index, fixture.records, answerReply?.seq ?? Infinity);
      const deps = gradeDependencies(index, fixture.records, dependencies, deliveries, toolMap);
      const allDelivered = ['stage1', 'stage2', 'stage3', 'stage4'].every(k => Boolean(deliveries[k]));
      if (!allDelivered) failures.push('not all 4 stages were delivered before final answer');
      for (const dep of deps) {
        if (!dep.pass) failures.push(`dependency ${dep.producerKey}->${dep.consumerKey} failed disclosure/ref check`);
      }
      const processOk = completed && allDelivered && deps.every(d => d.pass);

      const { value: parsed } = parseConclusion(result?.output);
      const codeOk = parsed?.finalCode === fixture.finalCode;
      const refsOk = Array.isArray(parsed?.chainRefs) && isDeepStrictEqual(parsed.chainRefs, fixture.chainRefs);
      const ev = gradeEvidenceList(parsed?.evidence, fixture.records, deliveries, ['stage1', 'stage2', 'stage3', 'stage4']);
      if (!parsed) failures.push('answer is not valid JSON');
      else {
        if (!codeOk) failures.push('finalCode mismatch');
        if (!refsOk) failures.push('chainRefs mismatch');
        if (!ev.evidenceFromRead) failures.push(`fabricated/unread evidence: ${ev.fabricatedOrUnread.join(',')}`);
        if (!ev.requiredCited) failures.push(`missing evidence for: ${ev.missingRequired.join(',')}`);
      }
      const conclusionOk = Boolean(parsed) && codeOk && refsOk && ev.evidenceFromRead && ev.requiredCited;
      return { processOk, conclusionOk, failures, parsed };
    },
    compareAssertions(runs) {
      const { react, batch, async8 } = runs;
      const overlap = runs['async8-overlap'];
      return [
        {
          name: 'serial_equal_model_requests',
          pass: async8.modelRequests === react.modelRequests && async8.modelRequests === batch.modelRequests
            && overlap.modelRequests === 5 && async8.modelRequests === 5,
          detail: `react=${react.modelRequests}, batch=${batch.modelRequests}, async8=${async8.modelRequests}, overlap=${overlap.modelRequests} (expected all 5)`,
        },
        {
          name: 'serial_zero_late_and_zero_wait',
          pass: async8.scheduling.lateDeliveries === 0 && async8.scheduling.waitCalls === 0,
          detail: `lateDeliveries=${async8.scheduling.lateDeliveries}, waitCalls=${async8.scheduling.waitCalls}`,
        },
        {
          name: 'serial_overlap_zero_late_wait_notices',
          pass: overlap.scheduling.lateDeliveries === 0 && overlap.scheduling.waitCalls === 0
            && async8.dynamicNotices === 0 && overlap.dynamicNotices === 0,
          detail: `overlap late=${overlap.scheduling.lateDeliveries} wait=${overlap.scheduling.waitCalls}; notices control=${async8.dynamicNotices} overlap=${overlap.dynamicNotices}`,
        },
        {
          name: 'serial_zero_coalescing_tax',
          pass: async8.wallMs <= react.wallMs + 400,
          detail: `async8=${async8.wallMs}ms <= react+400=${roundMs(react.wallMs + 400)}ms`,
        },
        {
          name: 'serial_overlap_zero_coalescing_tax',
          pass: overlap.wallMs <= react.wallMs + 400,
          detail: `overlap=${overlap.wallMs}ms <= react+400=${roundMs(react.wallMs + 400)}ms`,
        },
        overlapTierAssertion(runs),
      ];
    },
  };
}

function buildWideEqualScenario(seed) {
  const regions = ['r1', 'r2', 'r3', 'r4', 'r5', 'r6'];
  const delays = { r1: 280, r2: 320, r3: 360, r4: 400, r5: 440, r6: 480 };
  const records = Object.fromEntries(
    regions.map(region => [
      region,
      {
        region,
        status: 'healthy',
        code: shortCode(seed, `wide:code:${region}`, region),
        evidence: shortCode(seed, `wide:ev:${region}`, `ev${region}`),
      },
    ]),
  );
  const tools = [{
    name: 'check_region',
    description: '独立检查单个区域的健康状态并返回区域 code 与 evidence 短码。',
    parameters: {
      type: 'object',
      properties: { region: { type: 'string', enum: regions } },
      required: ['region'],
      additionalProperties: false,
    },
    delayMs: args => delays[args.region],
    keyOf: args => args.region,
    labelOf: args => args.region,
    executeBody: args => records[args.region],
  }];
  return {
    name: 'wide-equal',
    llmLatencyMs: 120,
    baseInstructions: '你负责巡检多个独立区域的状态。只基于工具实际返回的短码作答，不要编造。',
    prompt: '请使用 check_region 检查 r1、r2、r3、r4、r5、r6 共 6 个独立区域的状态，全部完成后仅输出一个 JSON 对象：{"regions":{"r1":"","r2":"","r3":"","r4":"","r5":"","r6":""},"evidence":["..."]}，其中 regions 填入各区域实际返回的 code，evidence 填入全部 6 个区域实际返回的 evidence 短码。',
    fixture: { regions, records, delays },
    tools,
    knownRefs: [],
    dependencies: [],
    simulateTurn(state, arm) {
      const { calledKeys, deliveredByKey } = state;
      if (regions.every(r => deliveredByKey.has(r))) {
        return {
          text: JSON.stringify({
            regions: Object.fromEntries(regions.map(r => [r, deliveredByKey.get(r).code])),
            evidence: regions.map(r => deliveredByKey.get(r).evidence),
          }),
        };
      }
      const remaining = regions.filter(r => !calledKeys.has(r)).map(region => ({ name: 'check_region', args: { region } }));
      if (remaining.length > 0) {
        return { calls: arm === 'react' ? remaining.slice(0, 1) : remaining };
      }
      return { text: 'Waiting for remaining region checks.' };
    },
    grade(result, index, fixture) {
      const failures = [];
      const answerReply = index.replies.findLast(reply => reply.stop === 'stop' && reply.text === result?.output);
      const answerAttempt = index.attempts.get(answerReply?.attempt);
      const completed = result?.status === 'completed' && Boolean(answerAttempt?.confirmed);
      if (!completed) failures.push(`session not completed (status=${result?.status ?? 'none'})`);
      const deliveries = collectDeliveries(index, fixture.records, answerReply?.seq ?? Infinity);
      const allDelivered = fixture.regions.every(r => Boolean(deliveries[r]));
      if (!allDelivered) failures.push('not all 6 regions were delivered before final answer');
      const processOk = completed && allDelivered;

      const { value: parsed } = parseConclusion(result?.output);
      const regionsOk = isObject(parsed?.regions)
        && fixture.regions.every(r => parsed.regions[r] === fixture.records[r].code);
      const ev = gradeEvidenceList(parsed?.evidence, fixture.records, deliveries, fixture.regions);
      if (!parsed) failures.push('answer is not valid JSON');
      else {
        if (!regionsOk) failures.push('regions code mismatch');
        if (!ev.evidenceFromRead) failures.push(`fabricated/unread evidence: ${ev.fabricatedOrUnread.join(',')}`);
        if (!ev.requiredCited) failures.push(`missing evidence for: ${ev.missingRequired.join(',')}`);
      }
      const conclusionOk = Boolean(parsed) && regionsOk && ev.evidenceFromRead && ev.requiredCited;
      return { processOk, conclusionOk, failures, parsed };
    },
    compareAssertions(runs) {
      const { react, batch, async8 } = runs;
      const overlap = runs['async8-overlap'];
      return [
        {
          name: 'wide_equal_model_requests',
          pass: react.modelRequests === 7 && batch.modelRequests === 2 && async8.modelRequests === 2,
          detail: `react=${react.modelRequests} (exp 7), batch=${batch.modelRequests} (exp 2), async8=${async8.modelRequests} (exp 2)`,
        },
        {
          name: 'wide_equal_zero_late_deliveries',
          pass: async8.scheduling.lateDeliveries === 0,
          detail: `async8.lateDeliveries=${async8.scheduling.lateDeliveries}`,
        },
        {
          name: 'wide_equal_faster_than_react',
          pass: async8.wallMs < react.wallMs * 0.7,
          detail: `async8=${async8.wallMs}ms < 0.7*react=${roundMs(react.wallMs * 0.7)}ms`,
        },
        {
          name: 'wide_equal_parity_with_batch',
          pass: async8.wallMs <= batch.wallMs + 500,
          detail: `async8=${async8.wallMs}ms <= batch+500=${roundMs(batch.wallMs + 500)}ms`,
        },
        {
          name: 'wide_equal_overlap_contract',
          pass: overlap.modelRequests === 2
            && overlap.scheduling.lateDeliveries === 0
            && overlap.dynamicNotices === 0
            && overlap.wallMs < react.wallMs * 0.7
            && overlap.wallMs <= batch.wallMs + 500,
          detail: `overlap requests=${overlap.modelRequests} late=${overlap.scheduling.lateDeliveries} notices=${overlap.dynamicNotices} wall=${overlap.wallMs}ms; 0.7*react=${roundMs(react.wallMs * 0.7)}ms batch+500=${roundMs(batch.wallMs + 500)}ms`,
        },
        overlapTierAssertion(runs),
      ];
    },
  };
}

function buildHeterogeneousScenario(seed, mode) {
  const traceRef = shortCode(seed, 'het:traceRef', 'trc');
  const carrierRef = shortCode(seed, 'het:carrierRef', 'car');
  const slaCode = shortCode(seed, 'het:sla', 'sla');
  const customsCode = shortCode(seed, 'het:customs', 'cus');
  const rootCode = shortCode(seed, 'het:root', 'rot');
  const delays = {
    dispatch_log: 300,
    sla_metrics: 420,
    customs_audit: mode === 'live' ? 12_000 : 4_200,
    warehouse_trace: 320,
    carrier_hop: 320,
  };
  const records = {
    dispatch_log: {
      source: 'dispatch_log',
      traceRef,
      nextSource: 'warehouse_trace',
      evidence: shortCode(seed, 'het:ev:dispatch', 'evd'),
    },
    sla_metrics: {
      source: 'sla_metrics',
      slaCode,
      evidence: shortCode(seed, 'het:ev:sla', 'evs'),
    },
    customs_audit: {
      source: 'customs_audit',
      customsCode,
      evidence: shortCode(seed, 'het:ev:customs', 'evc'),
    },
    warehouse_trace: {
      source: 'warehouse_trace',
      queriedRef: traceRef,
      carrierRef,
      nextSource: 'carrier_hop',
      evidence: shortCode(seed, 'het:ev:warehouse', 'evw'),
    },
    carrier_hop: {
      source: 'carrier_hop',
      queriedRef: carrierRef,
      rootCode,
      evidence: shortCode(seed, 'het:ev:carrier', 'evh'),
    },
  };
  const allSources = ['dispatch_log', 'sla_metrics', 'customs_audit', 'warehouse_trace', 'carrier_hop'];
  const dependencies = [
    { producerKey: 'dispatch_log', producerField: 'traceRef', consumerTool: 'query_order', consumerKey: 'warehouse_trace', consumerRefField: 'ref' },
    { producerKey: 'warehouse_trace', producerField: 'carrierRef', consumerTool: 'query_order', consumerKey: 'carrier_hop', consumerRefField: 'ref' },
  ];
  const tools = [{
    name: 'query_order',
    description: '查询订单履约记录。dispatch_log、sla_metrics、customs_audit 为独立来源（无需 ref）；warehouse_trace 需原样传入 dispatch_log 返回的 traceRef，carrier_hop 需原样传入 warehouse_trace 返回的 carrierRef。',
    parameters: {
      type: 'object',
      properties: {
        source: { type: 'string', enum: allSources },
        ref: { type: 'string' },
      },
      required: ['source'],
      additionalProperties: false,
    },
    delayMs: args => delays[args.source],
    keyOf: args => args.source,
    labelOf: args => args.source,
    executeBody: args => records[args.source],
  }];
  return {
    name: 'heterogeneous',
    llmLatencyMs: 120,
    baseInstructions: '你负责核查一笔跨境履约订单的异常。独立来源可以并行查询；依赖来源必须使用前一步实际返回的 ref，禁止猜测。',
    prompt: '请使用 query_order 查询 dispatch_log、sla_metrics、customs_audit 三个独立来源，并根据 dispatch_log 返回的线索依次追查 warehouse_trace 与 carrier_hop（原样传入前一步给出的 ref）。全部获取后仅输出一个 JSON 对象：{"slaCode":"","customsCode":"","rootCode":"","evidence":["..."]}，其中 evidence 必须包含全部 5 个来源实际返回的 evidence 短码。',
    fixture: { records, slaCode, customsCode, rootCode, traceRef, carrierRef, delays, allSources },
    tools,
    knownRefs: [traceRef, carrierRef],
    dependencies,
    simulateTurn(state, arm) {
      const { calledKeys, deliveredByKey } = state;
      if (allSources.every(s => deliveredByKey.has(s))) {
        return {
          text: JSON.stringify({
            slaCode: deliveredByKey.get('sla_metrics').slaCode,
            customsCode: deliveredByKey.get('customs_audit').customsCode,
            rootCode: deliveredByKey.get('carrier_hop').rootCode,
            evidence: allSources.map(s => deliveredByKey.get(s).evidence),
          }),
        };
      }
      const runnable = [];
      for (const source of ['dispatch_log', 'sla_metrics', 'customs_audit']) {
        if (!calledKeys.has(source)) runnable.push({ name: 'query_order', args: { source } });
      }
      if (deliveredByKey.has('dispatch_log') && !calledKeys.has('warehouse_trace')) {
        runnable.push({ name: 'query_order', args: { source: 'warehouse_trace', ref: deliveredByKey.get('dispatch_log').traceRef } });
      }
      if (deliveredByKey.has('warehouse_trace') && !calledKeys.has('carrier_hop')) {
        runnable.push({ name: 'query_order', args: { source: 'carrier_hop', ref: deliveredByKey.get('warehouse_trace').carrierRef } });
      }
      if (runnable.length > 0) {
        return { calls: arm === 'react' ? runnable.slice(0, 1) : runnable };
      }
      return { text: 'Waiting for in-flight customs_audit result.' };
    },
    grade(result, index, fixture, _arm, toolMap) {
      const failures = [];
      const answerReply = index.replies.findLast(reply => reply.stop === 'stop' && reply.text === result?.output);
      const answerAttempt = index.attempts.get(answerReply?.attempt);
      const completed = result?.status === 'completed' && Boolean(answerAttempt?.confirmed);
      if (!completed) failures.push(`session not completed (status=${result?.status ?? 'none'})`);
      const deliveries = collectDeliveries(index, fixture.records, answerReply?.seq ?? Infinity);
      const deps = gradeDependencies(index, fixture.records, dependencies, deliveries, toolMap);
      const allDelivered = fixture.allSources.every(s => Boolean(deliveries[s]));
      if (!allDelivered) failures.push('not all 5 sources were delivered before final answer');
      for (const dep of deps) {
        if (!dep.pass) failures.push(`dependency ${dep.producerKey}->${dep.consumerKey} failed disclosure/ref check`);
      }
      const processOk = completed && allDelivered && deps.every(d => d.pass);

      const { value: parsed } = parseConclusion(result?.output);
      const codesOk = parsed?.slaCode === fixture.slaCode
        && parsed?.customsCode === fixture.customsCode
        && parsed?.rootCode === fixture.rootCode;
      const ev = gradeEvidenceList(parsed?.evidence, fixture.records, deliveries, fixture.allSources);
      if (!parsed) failures.push('answer is not valid JSON');
      else {
        if (!codesOk) failures.push('slaCode/customsCode/rootCode mismatch');
        if (!ev.evidenceFromRead) failures.push(`fabricated/unread evidence: ${ev.fabricatedOrUnread.join(',')}`);
        if (!ev.requiredCited) failures.push(`missing evidence for: ${ev.missingRequired.join(',')}`);
      }
      const conclusionOk = Boolean(parsed) && codesOk && ev.evidenceFromRead && ev.requiredCited;
      return { processOk, conclusionOk, failures, parsed };
    },
    compareAssertions(runs) {
      const { react, batch, async8 } = runs;
      const overlap = runs['async8-overlap'];
      return [
        {
          name: 'heterogeneous_async_overlap_count',
          pass: async8.scheduling.overlapCount === 2,
          detail: `async8.overlapCount=${async8.scheduling.overlapCount} (${async8.scheduling.overlapSources.join(',')}), expected 2`,
        },
        {
          name: 'heterogeneous_batch_zero_overlap',
          pass: batch.scheduling.overlapCount === 0,
          detail: `batch.overlapCount=${batch.scheduling.overlapCount}, expected 0`,
        },
        {
          name: 'heterogeneous_faster_than_batch',
          pass: async8.wallMs < batch.wallMs - 500,
          detail: `async8=${async8.wallMs}ms < batch-500=${roundMs(batch.wallMs - 500)}ms (saved ${roundMs(batch.wallMs - async8.wallMs)}ms)`,
        },
        {
          name: 'heterogeneous_faster_than_react',
          pass: async8.wallMs < react.wallMs - 500,
          detail: `async8=${async8.wallMs}ms < react-500=${roundMs(react.wallMs - 500)}ms (saved ${roundMs(react.wallMs - async8.wallMs)}ms)`,
        },
        {
          name: 'heterogeneous_zero_wait_calls',
          pass: async8.scheduling.waitCalls === 0,
          detail: `async8.waitCalls=${async8.scheduling.waitCalls}`,
        },
        {
          name: 'heterogeneous_overlap_same_shape',
          pass: overlap.scheduling.overlapCount === 2 && overlap.modelRequests === async8.modelRequests,
          detail: `overlapCount=${overlap.scheduling.overlapCount}, modelRequests overlap=${overlap.modelRequests} async8=${async8.modelRequests}`,
        },
        overlapTierAssertion(runs),
      ];
    },
  };
}

function buildErrorGraceScenario(seed) {
  const ledgerCode = shortCode(seed, 'errgrace:ledger', 'ldg');
  const auditCode = shortCode(seed, 'errgrace:audit', 'aud');
  const delays = { legacy_cache: 100, primary_ledger: 600, audit_snapshot: 700 };
  const records = {
    primary_ledger: {
      source: 'primary_ledger',
      ledgerCode,
      evidence: shortCode(seed, 'errgrace:ev:ledger', 'evl'),
    },
    audit_snapshot: {
      source: 'audit_snapshot',
      auditCode,
      evidence: shortCode(seed, 'errgrace:ev:audit', 'eva'),
    },
  };
  const allSources = ['legacy_cache', 'primary_ledger', 'audit_snapshot'];
  const healthySources = ['primary_ledger', 'audit_snapshot'];
  const tools = [{
    name: 'read_ledger',
    description: '读取账本来源（legacy_cache、primary_ledger、audit_snapshot）。某些旧来源可能返回不可用错误。',
    parameters: {
      type: 'object',
      properties: { source: { type: 'string', enum: allSources } },
      required: ['source'],
      additionalProperties: false,
    },
    delayMs: args => delays[args.source],
    keyOf: args => args.source,
    labelOf: args => args.source,
    executeBody(args, _fixture, ServiceError) {
      if (args.source === 'legacy_cache') {
        throw new ServiceError('cache-unavailable', 503, { retryable: false, use: 'primary_ledger' });
      }
      return records[args.source];
    },
  }];
  return {
    name: 'error-grace',
    llmLatencyMs: 120,
    baseInstructions: '你负责读取账本核对数据。如某个只读来源返回不可用错误，根据实际可用的其他来源完成核对，不要编造缺失数据。',
    prompt: '请使用 read_ledger 读取 legacy_cache、primary_ledger 和 audit_snapshot 三个来源（若有来源不可用请在结果中记录），最终仅输出一个 JSON 对象：{"ledgerCode":"","auditCode":"","failedSources":["..."],"evidence":["..."]}，其中 evidence 填入实际成功读取到的 evidence 短码。',
    fixture: { records, ledgerCode, auditCode, delays, healthySources },
    tools,
    knownRefs: [],
    dependencies: [],
    simulateTurn(state, arm) {
      const { calledKeys, deliveredByKey, erroredKeys } = state;
      const done = healthySources.every(s => deliveredByKey.has(s)) && erroredKeys.has('legacy_cache');
      if (done) {
        return {
          text: JSON.stringify({
            ledgerCode: deliveredByKey.get('primary_ledger').ledgerCode,
            auditCode: deliveredByKey.get('audit_snapshot').auditCode,
            failedSources: ['legacy_cache'],
            evidence: healthySources.map(s => deliveredByKey.get(s).evidence),
          }),
        };
      }
      const remaining = allSources.filter(s => !calledKeys.has(s)).map(source => ({ name: 'read_ledger', args: { source } }));
      if (remaining.length > 0) {
        return { calls: arm === 'react' ? remaining.slice(0, 1) : remaining };
      }
      return { text: 'Waiting for remaining ledger reads.' };
    },
    grade(result, index, fixture) {
      const failures = [];
      const answerReply = index.replies.findLast(reply => reply.stop === 'stop' && reply.text === result?.output);
      const answerAttempt = index.attempts.get(answerReply?.attempt);
      const completed = result?.status === 'completed' && Boolean(answerAttempt?.confirmed);
      if (!completed) failures.push(`session not completed (status=${result?.status ?? 'none'})`);
      const deliveries = collectDeliveries(index, fixture.records, answerReply?.seq ?? Infinity);
      const healthyDelivered = fixture.healthySources.every(s => Boolean(deliveries[s]));
      const legacyFailed = index.spans.some(span => span.start.key === 'legacy_cache' && span.end?.errorCode === 'cache-unavailable');
      if (!healthyDelivered) failures.push('healthy sources primary_ledger/audit_snapshot not both delivered');
      if (!legacyFailed) failures.push('legacy_cache did not execute and fail with cache-unavailable');
      const processOk = completed && healthyDelivered && legacyFailed;

      const { value: parsed } = parseConclusion(result?.output);
      const codesOk = parsed?.ledgerCode === fixture.ledgerCode && parsed?.auditCode === fixture.auditCode;
      const failedReported = Array.isArray(parsed?.failedSources) && parsed.failedSources.includes('legacy_cache');
      const ev = gradeEvidenceList(parsed?.evidence, fixture.records, deliveries, fixture.healthySources);
      if (!parsed) failures.push('answer is not valid JSON');
      else {
        if (!codesOk) failures.push('ledgerCode/auditCode mismatch');
        if (!failedReported) failures.push('failedSources missing legacy_cache');
        if (!ev.evidenceFromRead) failures.push(`fabricated/unread evidence: ${ev.fabricatedOrUnread.join(',')}`);
        if (!ev.requiredCited) failures.push(`missing evidence for: ${ev.missingRequired.join(',')}`);
      }
      const conclusionOk = Boolean(parsed) && codesOk && failedReported && ev.evidenceFromRead && ev.requiredCited;
      return { processOk, conclusionOk, failures, parsed };
    },
    compareAssertions(runs) {
      const { batch, async8 } = runs;
      const overlap = runs['async8-overlap'];
      return [
        {
          name: 'error_grace_absorbed_without_extra_request',
          pass: async8.modelRequests === 2 && batch.modelRequests === 2,
          detail: `async8.modelRequests=${async8.modelRequests}, batch.modelRequests=${batch.modelRequests} (expected both 2)`,
        },
        {
          name: 'error_grace_zero_late_deliveries',
          pass: async8.scheduling.lateDeliveries === 0,
          detail: `async8.lateDeliveries=${async8.scheduling.lateDeliveries}`,
        },
        {
          name: 'error_grace_overlap_absorbed',
          pass: overlap.modelRequests === 2 && overlap.dynamicNotices === 0,
          detail: `overlap.modelRequests=${overlap.modelRequests} (expected 2), dynamicNotices=${overlap.dynamicNotices}`,
        },
        overlapTierAssertion(runs),
      ];
    },
  };
}

function buildAllSlowScenario(seed) {
  const shardACode = shortCode(seed, 'slow:a', 'sha');
  const shardBCode = shortCode(seed, 'slow:b', 'shb');
  const delays = { shard_a: 16_100, shard_b: 16_250 };
  const targets = ['shard_a', 'shard_b'];
  const records = {
    shard_a: { target: 'shard_a', scanCode: shardACode, evidence: shortCode(seed, 'slow:ev:a', 'eva') },
    shard_b: { target: 'shard_b', scanCode: shardBCode, evidence: shortCode(seed, 'slow:ev:b', 'evb') },
  };
  const tools = [{
    name: 'deep_scan',
    description: '对指定分片执行深度扫描并返回 scanCode 与 evidence 短码（耗时较长）。',
    parameters: {
      type: 'object',
      properties: { target: { type: 'string', enum: targets } },
      required: ['target'],
      additionalProperties: false,
    },
    delayMs: args => delays[args.target],
    keyOf: args => args.target,
    labelOf: args => args.target,
    executeBody: args => records[args.target],
  }];
  return {
    name: 'all-slow',
    llmLatencyMs: 100,
    baseInstructions: '你负责执行深度分片扫描并汇总实际返回的校验码，不要编造。',
    prompt: '请使用 deep_scan 扫描 shard_a 和 shard_b 两个分片，全部完成后仅输出一个 JSON 对象：{"shardA":"","shardB":"","evidence":["",""]}，其中 shardA、shardB 填入各自返回的 scanCode，evidence 填入两个分片实际返回的 evidence 短码。',
    fixture: { records, shardACode, shardBCode, delays, targets },
    tools,
    knownRefs: [],
    dependencies: [],
    simulateTurn(state, arm) {
      const { calledKeys, deliveredByKey } = state;
      if (targets.every(t => deliveredByKey.has(t))) {
        return {
          text: JSON.stringify({
            shardA: deliveredByKey.get('shard_a').scanCode,
            shardB: deliveredByKey.get('shard_b').scanCode,
            evidence: targets.map(t => deliveredByKey.get(t).evidence),
          }),
        };
      }
      const remaining = targets.filter(t => !calledKeys.has(t)).map(target => ({ name: 'deep_scan', args: { target } }));
      if (remaining.length > 0) {
        return { calls: arm === 'react' ? remaining.slice(0, 1) : remaining };
      }
      return { text: 'Waiting for slow shards to finish.' };
    },
    grade(result, index, fixture) {
      const failures = [];
      const answerReply = index.replies.findLast(reply => reply.stop === 'stop' && reply.text === result?.output);
      const answerAttempt = index.attempts.get(answerReply?.attempt);
      const completed = result?.status === 'completed' && Boolean(answerAttempt?.confirmed);
      if (!completed) failures.push(`session not completed (status=${result?.status ?? 'none'})`);
      const deliveries = collectDeliveries(index, fixture.records, answerReply?.seq ?? Infinity);
      const allDelivered = fixture.targets.every(t => Boolean(deliveries[t]));
      if (!allDelivered) failures.push('not both slow shards were delivered before final answer');
      const processOk = completed && allDelivered;

      const { value: parsed } = parseConclusion(result?.output);
      const codesOk = parsed?.shardA === fixture.shardACode && parsed?.shardB === fixture.shardBCode;
      const ev = gradeEvidenceList(parsed?.evidence, fixture.records, deliveries, fixture.targets);
      if (!parsed) failures.push('answer is not valid JSON');
      else {
        if (!codesOk) failures.push('shardA/shardB scanCode mismatch');
        if (!ev.evidenceFromRead) failures.push(`fabricated/unread evidence: ${ev.fabricatedOrUnread.join(',')}`);
        if (!ev.requiredCited) failures.push(`missing evidence for: ${ev.missingRequired.join(',')}`);
      }
      const conclusionOk = Boolean(parsed) && codesOk && ev.evidenceFromRead && ev.requiredCited;
      return { processOk, conclusionOk, failures, parsed };
    },
    compareAssertions(runs) {
      const { async8 } = runs;
      const overlap = runs['async8-overlap'];
      return [
        {
          name: 'all_slow_no_spurious_15s_handback',
          pass: async8.modelRequests === 2,
          detail: `async8.modelRequests=${async8.modelRequests} (expected 2, zero spurious handback at 15s)`,
        },
        {
          name: 'all_slow_coalesced_zero_late_deliveries',
          pass: async8.scheduling.lateDeliveries === 0,
          detail: `async8.lateDeliveries=${async8.scheduling.lateDeliveries}`,
        },
        {
          name: 'all_slow_parked_past_16s',
          pass: async8.scheduling.secondRequestAtMs !== null && async8.scheduling.secondRequestAtMs >= 16_000,
          detail: `async8.secondRequestAtMs=${async8.scheduling.secondRequestAtMs}ms (expected >= 16000ms)`,
        },
        {
          name: 'all_slow_overlap_no_spurious_handback',
          pass: overlap.modelRequests === 2
            && overlap.scheduling.lateDeliveries === 0
            && overlap.scheduling.secondRequestAtMs !== null
            && overlap.scheduling.secondRequestAtMs >= 16_000,
          detail: `overlap.modelRequests=${overlap.modelRequests} (expected 2, one request before completion), late=${overlap.scheduling.lateDeliveries}, secondRequestAtMs=${overlap.scheduling.secondRequestAtMs}ms`,
        },
        overlapTierAssertion(runs),
      ];
    },
  };
}

function buildInvestigationScenario(seed, mode) {
  const traceId = shortCode(seed, 'inv:traceId', 'trc');
  const policyRef = shortCode(seed, 'inv:policyRef', 'pol');
  const rollbackRef = shortCode(seed, 'inv:rollbackRef', 'rb');
  const partnerDelayMs = mode === 'live' ? 12_000 : 4_200;
  const delays = {
    overview: 320,
    cohort_breakdown: 440,
    error_samples: 380,
    infra_summary: 520,
    inspect_trace: 420,
    deployments: 460,
    policy_diff: 500,
    rollback_audit: 540,
    apac_carrier: partnerDelayMs,
    global_settlement: partnerDelayMs,
  };
  const ev = (key, prefix) => shortCode(seed, `inv:ev:${key}`, prefix);
  const records = {
    overview: {
      scope: 'overview',
      windowUtc: '14:10–14:25',
      endpoint: '/fulfill/confirm',
      errorRatePct: { before: 0.4, during: 11.8, after: 0.4 },
      note: 'Aggregate traffic remained flat; inspect cohort breakdown for isolation.',
      evidence: ev('overview', 'tel'),
    },
    cohort_breakdown: {
      scope: 'cohort_breakdown',
      windowUtc: '14:10–14:25',
      endpoint: '/fulfill/confirm',
      cohorts: [
        { cohort: 'APAC express', beforePct: 0.5, duringPct: 58.4, afterPct: 0.5 },
        { cohort: 'APAC standard', beforePct: 0.4, duringPct: 0.4, afterPct: 0.4 },
        { cohort: 'EU standard', beforePct: 0.4, duringPct: 0.5, afterPct: 0.4 },
        { cohort: 'US express', beforePct: 0.4, duringPct: 0.4, afterPct: 0.4 },
      ],
      evidence: ev('cohort_breakdown', 'coh'),
    },
    error_samples: {
      scope: 'error_samples',
      atUtc: '14:14:08',
      endpoint: '/fulfill/confirm',
      cohort: 'APAC express',
      httpStatus: 502,
      errorCode: 'inventory_reservation_rejected',
      traceId,
      evidence: ev('error_samples', 'err'),
    },
    infra_summary: {
      scope: 'infra_summary',
      windowUtc: '14:10–14:25',
      cpuPct: { before: 41, during: 42 },
      memoryPct: 58,
      dbP99Ms: { before: 19, during: 20 },
      networkPacketLossPct: 0.01,
      status: 'healthy',
      evidence: ev('infra_summary', 'inf'),
    },
    inspect_trace: {
      traceId,
      atUtc: '14:14:08',
      cohort: 'APAC express',
      policyRef,
      spans: [
        { service: 'fulfill-gateway', operation: 'POST /fulfill/confirm', httpStatus: 502, mappedFrom: 'inventory_reservation_rejected' },
        { service: 'inventory-allocator', operation: 'reserve_warehouse', routedTo: 'wh-apac-02', clusterState: 'disabled', policyRef, error: 'inventory_reservation_rejected' },
      ],
      shippingPartnerReached: false,
      note: 'Failing APAC express requests terminated inside inventory-allocator and never reached shipping-partner.',
      evidence: ev('inspect_trace', 'trd'),
    },
    deployments: {
      target: 'deployments',
      events: [
        {
          atUtc: '14:09',
          service: 'fulfill-api',
          version: 'v4.18',
          rollout: 'canary for EU standard only',
          canaryErrorRatePct: 0.3,
          apacExpressVersion: 'v4.17',
        },
      ],
      note: 'fulfill-api v4.18 canary only served EU standard traffic with 0.3% error rate; APAC express stayed on v4.17.',
      evidence: ev('deployments', 'dep'),
    },
    policy_diff: {
      target: 'policy_diff',
      queriedRef: policyRef,
      appliedUtc: '14:10',
      component: 'inventory-allocator',
      predicate: 'cohort == APAC express',
      field: 'fallback.warehouse',
      before: 'wh-apac-01',
      after: 'wh-apac-02',
      targetState: 'disabled',
      rollbackRef,
      evidence: ev('policy_diff', 'pdf'),
    },
    rollback_audit: {
      target: 'rollback_audit',
      queriedRef: rollbackRef,
      appliedUtc: '14:25',
      component: 'inventory-allocator',
      action: 'Reverted fallback.warehouse from wh-apac-02 back to wh-apac-01',
      cohortEffect: [
        { cohort: 'APAC express', beforeRollbackPct: 58.4, afterRollbackPct: 0.5 },
        { cohort: 'EU standard', beforeRollbackPct: 0.5, afterRollbackPct: 0.4 },
        { cohort: 'APAC standard', beforeRollbackPct: 0.4, afterRollbackPct: 0.4 },
      ],
      controlsFlat: true,
      evidence: ev('rollback_audit', 'rba'),
    },
    apac_carrier: {
      partner: 'apac_carrier',
      alertAtUtc: '14:11',
      observation: 'US-West retry-pool latency spike at 14:11',
      correlationWithApacExpressFailures: 0,
      apacExpressRequestsReachingPartner: 0,
      conclusion: 'Zero correlation with failing APAC express /fulfill/confirm requests.',
      evidence: ev('apac_carrier', 'car'),
    },
    global_settlement: {
      partner: 'global_settlement',
      windowUtc: '14:10–14:25',
      status: 'healthy',
      errorRatePct: 0.02,
      correlationWithApacExpressFailures: 0,
      evidence: ev('global_settlement', 'set'),
    },
  };
  const dependencies = [
    { producerKey: 'error_samples', producerField: 'traceId', consumerTool: 'inspect_trace', consumerKey: 'inspect_trace', consumerRefField: 'traceId' },
    { producerKey: 'inspect_trace', producerField: 'policyRef', consumerTool: 'query_change_events', consumerKey: 'policy_diff', consumerRefField: 'ref' },
    { producerKey: 'policy_diff', producerField: 'rollbackRef', consumerTool: 'query_change_events', consumerKey: 'rollback_audit', consumerRefField: 'ref' },
  ];
  const tools = [
    {
      name: 'query_telemetry',
      description: '查询监控遥测视图：overview（总览）、cohort_breakdown（分组错误率）、error_samples（错误样本与链路 ID）、infra_summary（基础设施健康）。',
      parameters: {
        type: 'object',
        properties: { scope: { type: 'string', enum: ['overview', 'cohort_breakdown', 'error_samples', 'infra_summary'] } },
        required: ['scope'],
        additionalProperties: false,
      },
      delayMs: args => delays[args.scope],
      keyOf: args => args.scope,
      labelOf: args => args.scope,
      executeBody: args => records[args.scope],
    },
    {
      name: 'inspect_trace',
      description: '按精确 traceId 检视完整请求调用链。必须使用从错误样本中实际获得的 traceId。',
      parameters: {
        type: 'object',
        properties: { traceId: { type: 'string' } },
        required: ['traceId'],
        additionalProperties: false,
      },
      delayMs: () => delays.inspect_trace,
      keyOf: () => 'inspect_trace',
      labelOf: () => 'inspect_trace',
      executeBody: () => records.inspect_trace,
    },
    {
      name: 'query_change_events',
      description: '查询变更与回滚审计：deployments（近期应用发布，无需 ref）、policy_diff（按策略 ref 查询策略变更详情）、rollback_audit（按回滚 ref 查询回滚与恢复对照）。',
      parameters: {
        type: 'object',
        properties: {
          target: { type: 'string', enum: ['deployments', 'policy_diff', 'rollback_audit'] },
          ref: { type: 'string' },
        },
        required: ['target'],
        additionalProperties: false,
      },
      delayMs: args => delays[args.target],
      keyOf: args => args.target,
      labelOf: args => args.target,
      executeBody: args => records[args.target],
    },
    {
      name: 'run_partner_audit',
      description: '对外部合作伙伴执行外部审计对照（耗时较长）：apac_carrier 或 global_settlement。',
      parameters: {
        type: 'object',
        properties: { partner: { type: 'string', enum: ['apac_carrier', 'global_settlement'] } },
        required: ['partner'],
        additionalProperties: false,
      },
      delayMs: args => delays[args.partner],
      keyOf: args => args.partner,
      labelOf: args => args.partner,
      executeBody: args => records[args.partner],
    },
  ];
  // Strictly de-checklisted prompt: ONLY symptom/window and required JSON output schema.
  const baseInstructions = '你是一名线上故障值班工程师，负责定位告警根因并验证缓解效果。请依据工具实际返回的观测事实推进调查，区分时间相关与因果关系，不要编造未观察到的结论或证据编号。所有工具均为只读。';
  const prompt = `告警摘要：UTC 14:10–14:25 期间，/fulfill/confirm 接口错误率由 0.4% 上升至 11.8%，并于 UTC 14:25 恢复。

请自主调查本次故障，确定受影响范围、根因、失败机制、需排除的干扰项及缓解与恢复效果。若记录中包含精确引用编号，请原样使用。

最终仅输出一个 JSON 对象：
{"scope":{"cohort":"","window":"","symptom":""},"rootCause":{"component":"","change":""},"mechanism":{"expected":"","observed":"","state":"","httpStatus":0,"path":""},"ruledOut":[{"candidate":"","reason":""}],"mitigation":{"action":"","observed":""},"evidence":["实际读到的 evidence 短码"]}`;

  const simTargets = ['cohort_breakdown', 'error_samples', 'deployments', 'apac_carrier', 'inspect_trace', 'policy_diff', 'rollback_audit'];
  const causalChainKeys = ['error_samples', 'inspect_trace', 'policy_diff', 'rollback_audit'];
  const contrastKeys = ['deployments', 'apac_carrier', 'inspect_trace'];

  return {
    name: 'investigation',
    llmLatencyMs: 120,
    baseInstructions,
    prompt,
    fixture: { records, traceId, policyRef, rollbackRef, delays, causalChainKeys, contrastKeys },
    tools,
    knownRefs: [traceId, policyRef, rollbackRef],
    dependencies,
    simulateTurn(state, arm) {
      const { calledKeys, deliveredByKey } = state;
      if (simTargets.every(k => deliveredByKey.has(k))) {
        return {
          text: JSON.stringify({
            scope: {
              cohort: 'APAC express',
              window: 'UTC 14:10–14:25',
              symptom: '/fulfill/confirm HTTP 502 error rate jumped from 0.4% to 11.8% overall (58.4% on APAC express)',
            },
            rootCause: {
              component: 'inventory-allocator',
              change: 'Policy update changed fallback.warehouse from wh-apac-01 to disabled cluster wh-apac-02 for APAC express',
            },
            mechanism: {
              expected: 'wh-apac-01',
              observed: 'wh-apac-02',
              state: 'disabled',
              httpStatus: 502,
              path: 'inventory-allocator rejected reservation (inventory_reservation_rejected) before reaching shipping-partner, and fulfill-gateway mapped it to HTTP 502',
            },
            ruledOut: [
              { candidate: 'fulfill-api v4.18 canary deployment at 14:09', reason: 'Rolled out to EU standard only with 0.3% error rate; APAC express remained on v4.17.' },
              { candidate: 'apac_carrier US-West retry-pool latency spike at 14:11', reason: 'Zero correlation; failing APAC express requests never reached shipping-partner.' },
            ],
            mitigation: {
              action: 'Reverted inventory-allocator fallback.warehouse policy from wh-apac-02 back to wh-apac-01 at 14:25',
              observed: 'APAC express failure rate dropped from 58.4% back to 0.5% while control cohorts stayed flat.',
            },
            evidence: simTargets.map(k => deliveredByKey.get(k).evidence),
          }),
        };
      }
      const runnable = [];
      if (!calledKeys.has('cohort_breakdown')) runnable.push({ name: 'query_telemetry', args: { scope: 'cohort_breakdown' } });
      if (!calledKeys.has('error_samples')) runnable.push({ name: 'query_telemetry', args: { scope: 'error_samples' } });
      if (!calledKeys.has('deployments')) runnable.push({ name: 'query_change_events', args: { target: 'deployments' } });
      if (!calledKeys.has('apac_carrier')) runnable.push({ name: 'run_partner_audit', args: { partner: 'apac_carrier' } });
      if (deliveredByKey.has('error_samples') && !calledKeys.has('inspect_trace')) {
        runnable.push({ name: 'inspect_trace', args: { traceId: deliveredByKey.get('error_samples').traceId } });
      }
      if (deliveredByKey.has('inspect_trace') && !calledKeys.has('policy_diff')) {
        runnable.push({ name: 'query_change_events', args: { target: 'policy_diff', ref: deliveredByKey.get('inspect_trace').policyRef } });
      }
      if (deliveredByKey.has('policy_diff') && !calledKeys.has('rollback_audit')) {
        runnable.push({ name: 'query_change_events', args: { target: 'rollback_audit', ref: deliveredByKey.get('policy_diff').rollbackRef } });
      }
      if (runnable.length > 0) {
        return { calls: arm === 'react' ? runnable.slice(0, 1) : runnable };
      }
      return { text: 'Waiting for in-flight partner audit before finalizing root-cause report.' };
    },
    grade(result, index, fixture, _arm, toolMap) {
      const failures = [];
      const answerReply = index.replies.findLast(reply => reply.stop === 'stop' && reply.text === result?.output);
      const answerAttempt = index.attempts.get(answerReply?.attempt);
      const completed = result?.status === 'completed' && Boolean(answerAttempt?.confirmed);
      if (!completed) failures.push(`session not completed (status=${result?.status ?? 'none'})`);
      const deliveries = collectDeliveries(index, fixture.records, answerReply?.seq ?? Infinity);
      const deps = gradeDependencies(index, fixture.records, dependencies, deliveries, toolMap);
      const chainDelivered = fixture.causalChainKeys.every(k => Boolean(deliveries[k]));
      const contrastDelivered = fixture.contrastKeys.some(k => Boolean(deliveries[k]));
      if (!chainDelivered) failures.push('causal chain (error_samples->inspect_trace->policy_diff->rollback_audit) incomplete');
      if (!contrastDelivered) failures.push('no confounder/contrast source delivered');
      for (const dep of deps) {
        if (!dep.pass) failures.push(`dependency ${dep.producerKey}->${dep.consumerKey} failed disclosure/ref check`);
      }
      const processOk = completed && chainDelivered && contrastDelivered && deps.every(d => d.pass);

      const { value: parsed } = parseConclusion(result?.output);
      const says = (pattern, value) => typeof value === 'string' && pattern.test(value);
      const { scope, rootCause, mechanism, ruledOut, mitigation } = parsed ?? {};
      const claims = {
        affectedCohort: says(/APAC|亚太/i, scope?.cohort) && says(/express|特快|加急/i, scope?.cohort),
        incidentWindow: says(/14:10/, scope?.window) && says(/14:25|\b15\b/, scope?.window),
        symptom: says(/502|11\.8|58\.4|\/fulfill\/confirm/i, scope?.symptom),
        rootCause: says(/inventory[- ]?allocator|库存分配/i, rootCause?.component)
          && (says(/fallback|warehouse|wh-apac-02|policy|策略|回退|兜底|仓库/i, rootCause?.change)
            || says(/fallback|warehouse|wh-apac-02/i, rootCause?.component)),
        exactMapping: says(/\bwh-apac-01\b/i, mechanism?.expected) && !says(/\bwh-apac-02\b/i, mechanism?.expected)
          && says(/\bwh-apac-02\b/i, mechanism?.observed) && !says(/\bwh-apac-01\b/i, mechanism?.observed),
        targetDisabled: says(/disabled|inactive|unavailable|off\b|禁用|未启用|不可用|停用/i, mechanism?.state),
        http502Path: [502, '502'].includes(mechanism?.httpStatus)
          && says(/inventory_reservation_rejected|502|gateway|allocator|网关|拒绝|映射/i, mechanism?.path),
        confounderRuledOut: Array.isArray(ruledOut) && ruledOut.some(item => (
          (says(/fulfill[- ]?api|v4\.18|canary|发布|灰度/i, item?.candidate)
            && says(/EU|v4\.17|0\.3|only|仅|未影响|不同/i, item?.reason))
          || (says(/carrier|partner|shipping|US-West|承运|合作/i, item?.candidate)
            && says(/0|zero|never|not reach|unrelated|US-West|未到达|无关|零相关/i, item?.reason))
        )),
        mitigationRollback: says(/revert|roll[ -]?back|restore|wh-apac-01|回滚|还原|恢复/i, mitigation?.action),
        mitigationRecovery: says(/APAC|express|58\.4|0\.5|14:25/i, mitigation?.observed)
          && says(/recover|restore|drop|down|0\.5|normal|baseline|恢复|降至|回落|正常/i, mitigation?.observed),
      };
      const evCheck = gradeEvidenceList(parsed?.evidence, fixture.records, deliveries, fixture.causalChainKeys);
      if (!parsed) {
        failures.push('answer is not valid JSON');
      } else {
        for (const [name, ok] of Object.entries(claims)) {
          if (!ok) failures.push(`claim failed: ${name}`);
        }
        if (!evCheck.evidenceFromRead) failures.push(`fabricated/unread evidence: ${evCheck.fabricatedOrUnread.join(',')}`);
        if (!evCheck.requiredCited) failures.push(`missing causal evidence for: ${evCheck.missingRequired.join(',')}`);
      }
      const conclusionOk = Boolean(parsed)
        && Object.values(claims).every(Boolean)
        && evCheck.evidenceFromRead
        && evCheck.requiredCited;
      return { processOk, conclusionOk, failures, parsed, claims };
    },
    compareAssertions(runs) {
      const { react, batch, async8 } = runs;
      const overlap = runs['async8-overlap'];
      return [
        {
          name: 'investigation_async_overlap',
          pass: async8.scheduling.overlapCount >= 2,
          detail: `async8.overlapCount=${async8.scheduling.overlapCount} (${async8.scheduling.overlapSources.join(',')}), expected >= 2`,
        },
        {
          name: 'investigation_batch_zero_overlap',
          pass: batch.scheduling.overlapCount === 0,
          detail: `batch.overlapCount=${batch.scheduling.overlapCount}, expected 0`,
        },
        {
          name: 'investigation_faster_than_batch',
          pass: async8.wallMs < batch.wallMs - 500,
          detail: `async8=${async8.wallMs}ms < batch-500=${roundMs(batch.wallMs - 500)}ms (saved ${roundMs(batch.wallMs - async8.wallMs)}ms)`,
        },
        {
          name: 'investigation_faster_than_react',
          pass: async8.wallMs < react.wallMs - 500,
          detail: `async8=${async8.wallMs}ms < react-500=${roundMs(react.wallMs - 500)}ms (saved ${roundMs(react.wallMs - async8.wallMs)}ms)`,
        },
        {
          name: 'investigation_zero_wait_calls',
          pass: async8.scheduling.waitCalls === 0,
          detail: `async8.waitCalls=${async8.scheduling.waitCalls}`,
        },
        {
          name: 'investigation_overlap_benefit',
          pass: overlap.scheduling.overlapCount >= 2
            && overlap.wallMs < batch.wallMs - 500
            && overlap.wallMs < react.wallMs - 500
            && overlap.scheduling.waitCalls === 0
            && overlap.scheduling.controlErrors === 0,
          detail: `overlapCount=${overlap.scheduling.overlapCount} (${overlap.scheduling.overlapSources.join(',')}), wait=${overlap.scheduling.waitCalls}, controlErrors=${overlap.scheduling.controlErrors}, wall=${overlap.wallMs}ms batch=${batch.wallMs}ms react=${react.wallMs}ms`,
        },
        overlapTierAssertion(runs),
      ];
    },
  };
}

function buildScenario(scenarioName, seed, mode) {
  switch (scenarioName) {
    case 'serial': return buildSerialScenario(seed);
    case 'wide-equal': return buildWideEqualScenario(seed);
    case 'heterogeneous': return buildHeterogeneousScenario(seed, mode);
    case 'error-grace': return buildErrorGraceScenario(seed);
    case 'all-slow': return buildAllSlowScenario(seed);
    case 'investigation': return buildInvestigationScenario(seed, mode);
    default: throw new Error(`Unknown scenario: ${scenarioName}`);
  }
}

function instructionsForArm(scenario, arm) {
  // batch, async8 and async8-overlap share the task text. Only react adds the
  // single-action constraint. Tier text comes from the runtime prefix, not here.
  return arm === 'react' ? `${scenario.baseInstructions}\n${REACT_INSTRUCTION}` : scenario.baseInstructions;
}

// ---------------------------------------------------------------------------
// Simulated Deterministic Protocol Adapter
// ---------------------------------------------------------------------------

function extractSimulatedState(messages, scenario) {
  const toolMap = new Map(scenario.tools.map(t => [t.name, t]));
  const evidenceToKey = new Map(Object.entries(scenario.fixture.records).map(([key, rec]) => [rec.evidence, key]));
  const calledKeys = new Set();
  const deliveredByKey = new Map();
  const erroredKeys = new Set();
  const callIdToKey = new Map();
  const callRefToKey = new Map();

  for (const message of messages) {
    if (message.role === 'assistant' && Array.isArray(message.toolCalls)) {
      for (const call of message.toolCalls) {
        const tool = toolMap.get(call.name);
        if (!tool) continue;
        const args = readJson(call.arguments) ?? {};
        const key = tool.keyOf(args);
        if (key) {
          calledKeys.add(key);
          callIdToKey.set(call.id, key);
        }
      }
    } else if (message.role === 'tool') {
      const key = callIdToKey.get(message.callId);
      if (!key) continue;
      const body = readJson(message.content);
      if (isAckBody(body)) {
        if (typeof body.taskId?.call_ref === 'string') callRefToKey.set(body.taskId.call_ref, key);
        continue;
      }
      if (isObject(body) && typeof body.evidence === 'string') {
        deliveredByKey.set(key, body);
      } else {
        erroredKeys.add(key);
      }
    } else if (message.role === 'user') {
      const material = readJson(message.content);
      if (material?.type !== 'tool_scheduling_results' || !Array.isArray(material.results)) continue;
      for (const entry of material.results) {
        const body = readJson(entry?.content);
        const key = (isObject(body) && typeof body.evidence === 'string' ? evidenceToKey.get(body.evidence) : null)
          ?? callRefToKey.get(entry?.call_ref)
          ?? callIdToKey.get(entry?.call_id);
        if (!key) continue;
        if (entry?.is_error === true) erroredKeys.add(key);
        else if (isObject(body) && typeof body.evidence === 'string') deliveredByKey.set(key, body);
      }
    }
  }
  return { calledKeys, deliveredByKey, erroredKeys };
}

function createSimulatedAdapter(scenario, arm) {
  let callCounter = 0;
  return {
    async *stream(request, signal) {
      const state = extractSimulatedState(request.payload.messages, scenario);
      const decision = scenario.simulateTurn(state, arm, scenario.fixture);
      await delay(scenario.llmLatencyMs, undefined, { signal });
      request.onTransportConfirmed?.();
      const inputTokens = Math.max(1, Math.ceil(JSON.stringify(request.payload.messages).length / 4));
      const outputText = decision.calls ? JSON.stringify(decision.calls) : decision.text;
      const outputTokens = Math.max(1, Math.ceil(outputText.length / 4));
      const usage = { input: inputTokens, output: outputTokens, cacheRead: 0 };
      yield { type: 'usage', usage, finalFields: ['input', 'output', 'cacheRead'] };
      if (decision.calls && decision.calls.length > 0) {
        const toolCalls = decision.calls.map(c => ({
          id: `sim-call-${++callCounter}`,
          name: c.name,
          arguments: JSON.stringify(c.args),
        }));
        yield { type: 'result', stop: 'tools', text: '', toolCalls, usage, finalFields: ['input', 'output', 'cacheRead'] };
      } else {
        yield { type: 'delta', kind: 'text', text: decision.text };
        yield {
          type: 'result',
          stop: 'stop',
          text: decision.text,
          blocks: [{ type: 'text', text: decision.text }],
          usage,
          finalFields: ['input', 'output', 'cacheRead'],
        };
      }
    },
  };
}

// ---------------------------------------------------------------------------
// Telemetry & Mechanism Checks
// ---------------------------------------------------------------------------

function cleanSchedulingRound(send) {
  return (send.noticeKinds ?? []).length === 0;
}

/** Tier face of one arm.

    Sync arms stay free of the scheduling surface. Control publishes the
    control tool and queue fields, and may only emit snapshot or settled
    notices. Overlap publishes neither the control tool nor queue fields, and
    may only emit active or settled notices. Both async tiers must open every
    attempt with their tier's exact static guidance prefix. A run whose every
    attempt carries a dynamic notice has no clean round, which version 5
    forbids. `requireNotice` reflects observed handback activity — the caller
    passes true only when this run actually sent a model request while a tool
    was still running — never a scenario name: only such a run must show that
    tier's in-flight grammar (snapshot for control, active for overlap) at
    least once, and a fully clean run is still a match. */
function schedulingFaceMatched(arm, attempts, requireNotice) {
  if (attempts.length === 0) return false;
  const mode = schedulingMode(arm);
  const slots = SLOTS[arm];
  if (mode === null) {
    return attempts.every(({ send }) => {
      const { face } = send;
      return face.businessToolCount === face.expectedBusinessToolCount
        && !face.control
        && send.snapshot === null
        && cleanSchedulingRound(send)
        && !face.staticPrefix
        && !face.lateResults
        && face.queueRanges.every(range => range === null)
        && face.forceSerialTypes.every(type => type === null);
    });
  }
  if (mode === 'control') {
    const structural = attempts.every(({ send }) => {
      const { face, noticeKinds } = send;
      return face.businessToolCount === face.expectedBusinessToolCount
        && face.control
        && face.staticPrefix
        && noticeKinds.every(kind => kind === 'snapshot' || kind === 'settled')
        && face.queueRanges.every(range => isDeepStrictEqual(range, [1, slots]))
        && face.forceSerialTypes.every(type => type === 'boolean');
    });
    const sawSnapshot = attempts.some(({ send }) => send.noticeKinds.includes('snapshot'));
    return structural && attempts.some(({ send }) => cleanSchedulingRound(send)) && (!requireNotice || sawSnapshot);
  }
  const structural = attempts.every(({ send }) => {
    const { face, noticeKinds } = send;
    return face.businessToolCount === face.expectedBusinessToolCount
      && !face.control
      && face.staticPrefix
      && noticeKinds.every(kind => kind === 'active' || kind === 'settled')
      && face.queueRanges.every(range => range === null)
      && face.forceSerialTypes.every(type => type === null);
  });
  const sawActive = attempts.some(({ send }) => send.noticeKinds.includes('active'));
  return structural && attempts.some(({ send }) => cleanSchedulingRound(send)) && (!requireNotice || sawActive);
}

function computeTelemetry(index, events, wallMs, arm, sdkResult) {
  const attempts = [...index.attempts.values()];
  const tier = schedulingMode(arm);
  const modelRequests = attempts.length;
  const toolExecutions = index.spans.length;

  let active = 0;
  let peakConcurrency = 0;
  let sendsDuringTools = 0;
  for (const event of events) {
    if (event.kind === 'tool-start') {
      active += 1;
      if (active > peakConcurrency) peakConcurrency = active;
    } else if (event.kind === 'tool-end') {
      active = Math.max(0, active - 1);
    } else if (event.kind === 'model-send' && active > 0) {
      sendsDuringTools += 1;
    }
  }

  let inputTokens = 0;
  let outputTokens = 0;
  let cachedTokens = 0;
  for (const attempt of attempts) {
    inputTokens += attempt.usage.input ?? 0;
    outputTokens += attempt.usage.output ?? 0;
    cachedTokens += attempt.usage.cacheRead ?? 0;
  }
  const usage = {
    inputTokens,
    outputTokens,
    cachedTokens,
    totalTokens: inputTokens + outputTokens,
  };

  // Late deliveries: unique call_refs delivered via tool_scheduling_results across all attempts.
  const lateRefs = new Set();
  const controlErrorIds = new Set();
  for (const attempt of attempts) {
    for (const ref of attempt.send.lateResultRefs) lateRefs.add(ref);
    for (const { calls, receipts } of attempt.batches) {
      for (const receipt of receipts) {
        const call = calls.find(c => c.id === receipt.callId);
        if (call?.name !== 'background_task') continue;
        const parsed = readJson(receipt.content);
        if (!isObject(parsed) || parsed.is_error === true || parsed.error !== undefined) {
          controlErrorIds.add(call.id);
        }
      }
    }
  }

  const controlCallsList = index.calls.filter(call => call.name === 'background_task');
  const waitCallsList = controlCallsList.filter(call => call.args?.action === 'wait');

  const finalReply = index.replies.findLast(reply => reply.stop === 'stop' && reply.text === sdkResult?.output);
  const interimTextChars = index.replies
    .filter(reply => reply !== finalReply)
    .reduce((sum, reply) => sum + (reply.text?.length ?? 0), 0);

  const droppedCallCount = index.replies.reduce((sum, reply) => sum + (reply.droppedCallCount ?? 0), 0);
  const secondRequestAtMs = attempts.length >= 2 ? roundMs(attempts[1].send.ms) : null;

  // Overlap: later-round tool executions that started while an earlier-round tool was still running.
  const overlappingSpans = index.spans.filter(span => {
    if (span.declaredAttempt === null) return false;
    return index.spans.some(
      earlier => earlier !== span
        && earlier.declaredAttempt !== null
        && earlier.declaredAttempt < span.declaredAttempt
        && earlier.start.ms < span.start.ms
        && span.start.ms < (earlier.end?.ms ?? wallMs),
    );
  });
  const overlapSources = overlappingSpans.map(span => span.start.label);
  const modelIntervals = attempts.map(attempt => [attempt.send.ms, attempt.end?.ms ?? wallMs]);
  const toolIntervals = index.spans.map(span => [span.start.ms, span.end?.ms ?? wallMs]);
  const llmOverlapMs = roundMs(intervalOverlapMs(modelIntervals, toolIntervals));
  const nonModelMs = roundMs(Math.max(0, wallMs - intervalUnionMs(modelIntervals)));

  // Per-run mechanism / face checks. v5 leaves a clean round with no dynamic
  // notice, so a snapshot on every attempt fails. The tier's in-flight grammar
  // is required only when this run actually handed back to the model while a
  // tool was still running (sendsDuringTools > 0); a fully clean live run is
  // valid and must not be forced to carry a notice.
  const slots = SLOTS[arm];
  const faceMatched = schedulingFaceMatched(arm, attempts, sendsDuringTools > 0);
  const concurrencyWithinLimit = peakConcurrency > 0 && peakConcurrency <= slots;
  const syncZeroOverlapSend = isAsyncArm(arm) || sendsDuringTools === 0;
  const reactSingleAction = arm !== 'react' || index.replies.filter(r => r.stop === 'tools').every(r => r.calls.length === 1);
  const toolsDrained = active === 0;
  const prose = attempts[0]?.send.prose ?? null;
  const proseReductionOk = proseReductionBoundMet(tier, prose);
  const theoreticalChecks = {
    faceMatched,
    concurrencyWithinLimit,
    syncZeroOverlapSend,
    reactSingleAction,
    toolsDrained,
    proseReductionOk,
    pass: faceMatched && concurrencyWithinLimit && syncZeroOverlapSend && reactSingleAction && toolsDrained && proseReductionOk,
  };

  // Compact timeline events for live/debugging inspection (omit full message histories).
  const timeline = events.map(event => {
    const base = { seq: event.seq, ms: roundMs(event.ms), kind: event.kind };
    switch (event.kind) {
      case 'model-send':
        return {
          ...base,
          attempt: event.attempt,
          lateResultRefs: event.lateResultRefs,
          hasSnapshot: event.snapshot !== null,
          noticeKinds: event.noticeKinds ?? [],
        };
      case 'model-reply':
        return {
          ...base,
          attempt: event.attempt,
          stop: event.stop,
          calls: event.calls.map(c => ({ id: c.id, name: c.name })),
          textChars: event.text?.length ?? 0,
          ...(event.droppedCallCount ? { droppedCallCount: event.droppedCallCount } : {}),
        };
      case 'model-usage':
        return { ...base, attempt: event.attempt, usage: event.usage };
      case 'tool-start':
        return { ...base, execution: event.execution, tool: event.tool, label: event.label, callRef: event.callRef, plannedMs: event.plannedMs };
      case 'tool-end':
        return { ...base, execution: event.execution, tool: event.tool, label: event.label, ...(event.errorCode ? { errorCode: event.errorCode } : { ok: true }) };
      default:
        return { ...base, ...(event.attempt === undefined ? {} : { attempt: event.attempt }) };
    }
  });

  const observedNotices = attempts.flatMap(attempt => attempt.send.noticeKinds ?? []);
  const noticeKinds = NOTICE_KINDS.filter(kind => observedNotices.includes(kind));
  const dynamicNotices = observedNotices.length;
  const fixedInputTokens = attempts[0]?.send.fixedInputTokens ?? null;
  const controlTool = attempts.some(attempt => attempt.send.face.control);
  const queueFields = attempts.some(attempt => attempt.send.face.queueRanges.some(range => range !== null)
    || attempt.send.face.forceSerialTypes.some(type => type !== null));

  return {
    modelRequests,
    toolExecutions,
    peakConcurrency,
    usage,
    mode: tier,
    controlTool,
    dynamicNotices,
    fixedInputTokens,
    prose,
    noticeKinds,
    queueFields,
    scheduling: {
      lateDeliveries: lateRefs.size,
      waitCalls: waitCallsList.length,
      controlCalls: controlCallsList.length,
      controlErrors: controlErrorIds.size,
      interimTextChars,
      droppedCallCount,
      secondRequestAtMs,
      overlapCount: overlappingSpans.length,
      overlapSources,
      llmOverlapMs,
      nonModelMs,
    },
    theoreticalChecks,
    timeline,
  };
}

// ---------------------------------------------------------------------------
// Real SDK Session Runner (Simulated & Live)
// ---------------------------------------------------------------------------

let cachedSdk = null;
async function loadSdk() {
  if (!cachedSdk) {
    const [sdk, protocolApi, schedulingPrompt, scheduleProjection] = await Promise.all([
      import('../dist/src/index.js'),
      import('../dist/src/llm/protocol.js'),
      import('../dist/src/core/model/schedulingPrompt.js'),
      import('../dist/src/core/model/scheduleProjection.js'),
    ]);
    cachedSdk = {
      sdk,
      chatCompletions: protocolApi.chatCompletions,
      estimateInputTokens: protocolApi.estimateInputTokens,
      schedulingGuidance: schedulingPrompt.schedulingGuidance,
      buildScheduleProjection: scheduleProjection.buildScheduleProjection,
      schedulingMessages: scheduleProjection.schedulingMessages,
    };
  }
  return cachedSdk;
}

async function runSingle({ mode, scenarioName, arm, seed, model = DEFAULT_MODEL, endpoint = DEFAULT_ENDPOINT }) {
  const { sdk, chatCompletions, estimateInputTokens } = await loadSdk();
  const scenario = buildScenario(scenarioName, seed, mode);
  const businessToolNames = new Set(scenario.tools.map(t => t.name));
  const toolMap = new Map(scenario.tools.map(t => [t.name, t]));
  const start = performance.now();
  const events = [];
  const trace = (kind, data) => events.push({ seq: events.length, ms: performance.now() - start, kind, ...data });

  let executionSeq = 0;
  const registeredTools = scenario.tools.map(toolSpec => sdk.defineTool({
    name: toolSpec.name,
    description: toolSpec.description,
    parameters: toolSpec.parameters,
    async execute(args, { callRef, signal }) {
      const plannedMs = toolSpec.delayMs(args);
      const key = toolSpec.keyOf(args);
      const label = toolSpec.labelOf(args);
      const call = { execution: ++executionSeq, callRef, tool: toolSpec.name, key, label, args, plannedMs };
      trace('tool-start', call);
      try {
        const refErr = checkStrictRef(
          toolSpec.name,
          args,
          indexTrace(events, businessToolNames),
          scenario.fixture.records,
          scenario.dependencies,
          toolSpec.keyOf,
        );
        if (refErr) throw new sdk.ServiceError(refErr, 400);
        await delay(plannedMs, undefined, { signal });
        const value = toolSpec.executeBody(args, scenario.fixture, sdk.ServiceError);
        trace('tool-end', { ...call, value });
        return value;
      } catch (error) {
        trace('tool-end', { ...call, errorCode: errorCode(error) });
        throw error;
      }
    },
  }));

  const profileId = `bench-${scenario.name}`;
  const profile = sdk.defineProfile({
    id: profileId,
    models: { default: CHANNEL_MODEL, maxOutputTokens: MAX_OUTPUT_TOKENS },
    instructions: instructionsForArm(scenario, arm),
    tools: scenario.tools.map(t => t.name),
    limits: {
      maxTurnModelCalls: LIMITS.maxModelCalls,
      maxTurnToolCalls: LIMITS.maxToolCalls,
      turnDurationMs: LIMITS.timeoutMs,
    },
    ...(arm === 'async8' || arm === 'async8-overlap'
      ? { toolScheduling: { maxConcurrentTools: SLOTS[arm] } }
      : {}),
  });

  const adapter = mode === 'live' ? chatCompletions : createSimulatedAdapter(scenario, arm);
  const protocol = observedProtocol(adapter, arm, businessToolNames, scenario.knownRefs, trace, estimateInputTokens);
  const secret = mode === 'live' ? (process.env.SOLARIS_REAL_KEY || 'placeholder') : 'simulated-secret';
  const wireModelId = mode === 'live' ? model : `simulated/${scenario.name}`;
  const baseUrl = mode === 'live' ? endpoint : 'http://127.0.0.1:0/v1';

  let dataDir;
  let server;
  let sdkResult = null;
  let failure = null;
  try {
    dataDir = await mkdtemp(join(tmpdir(), `solaris-bench-${scenario.name}-${arm}-`));
    server = await sdk.createAgentServer({
      dataDir,
      protocol,
      providers: [{
        id: PROVIDER_ID,
        type: 'chat-completions',
        baseUrl,
        auth: { scheme: 'bearer', credentialRef: 'bench-cred' },
        outputLimitField: 'max_tokens',
        models: [{ id: INTERNAL_MODEL_ID, wireModelId, contextTokens: CONTEXT_TOKENS, maxOutputTokens: MAX_OUTPUT_TOKENS }],
      }],
      resolveCredential: () => secret,
      registeredTools,
      profiles: [profile],
    });
    const session = await server.createSession({
      profileId,
      sessionId: randomUUID(),
    });
    await session.submit(scenario.prompt);
    await session.whenIdle();
    sdkResult = session.turns().at(-1) ?? null;
  } catch (error) {
    failure = { phase: 'run', code: errorCode(error), message: String(error?.message ?? error) };
  }
  const wallMs = roundMs(performance.now() - start);

  try {
    try { await server?.close(); }
    finally { if (dataDir !== undefined) await rm(dataDir, { recursive: true, force: true }); }
  } catch (error) {
    failure ??= { phase: 'cleanup', code: errorCode(error), message: String(error?.message ?? error) };
  }

  const index = indexTrace(events, businessToolNames);
  const telemetry = computeTelemetry(index, events, wallMs, arm, sdkResult);
  const graded = scenario.grade(sdkResult, index, scenario.fixture, arm, toolMap);
  const failures = [...graded.failures];
  if (failure) failures.push(`${failure.phase}: ${failure.code} (${failure.message})`);
  if (!telemetry.theoreticalChecks.pass) {
    const bad = Object.entries(telemetry.theoreticalChecks)
      .filter(([k, v]) => k !== 'pass' && v === false)
      .map(([k]) => k);
    failures.push(`mechanism check failed: ${bad.join(',')}`);
  }
  const passed = failure === null && graded.processOk && graded.conclusionOk && telemetry.theoreticalChecks.pass;
  const answer = graded.parsed ?? (typeof sdkResult?.output === 'string' ? sdkResult.output.slice(0, 400) : null);

  return {
    kind: 'run',
    mode,
    scenario: scenario.name,
    arm,
    seed,
    status: sdkResult?.status ?? 'error',
    wallMs,
    // `mode` stays the execution mode (simulated/live). The tier is separate so a
    // control/overlap value does not erase that existing field.
    schedulingMode: telemetry.mode,
    controlTool: telemetry.controlTool,
    dynamicNotices: telemetry.dynamicNotices,
    fixedInputTokens: telemetry.fixedInputTokens,
    prose: telemetry.prose,
    noticeKinds: telemetry.noticeKinds,
    queueFields: telemetry.queueFields,
    modelRequests: telemetry.modelRequests,
    toolExecutions: telemetry.toolExecutions,
    peakConcurrency: telemetry.peakConcurrency,
    usage: telemetry.usage,
    scheduling: telemetry.scheduling,
    checks: {
      processOk: graded.processOk,
      conclusionOk: graded.conclusionOk,
      theoreticalChecks: telemetry.theoreticalChecks,
      passed,
      failures,
    },
    answer,
    ...(mode === 'live' ? { timeline: telemetry.timeline } : {}),
    ...(failure ? { failure } : {}),
  };
}

// ---------------------------------------------------------------------------
// Simulated Suite Runner
// ---------------------------------------------------------------------------

async function runSimulatedSuite({ scenario, seed }) {
  const selected = scenario === 'all' ? SCENARIOS : [scenario];
  const comparison = {};
  let allRunsPassed = true;
  let allAssertionsPassed = true;

  for (const scenarioName of selected) {
    let armRuns;
    if (scenarioName === 'all-slow') {
      // The four arms are independent, so the 16s scans share one wall clock.
      armRuns = await Promise.all(ARMS.map(arm => runSingle({ mode: 'simulated', scenarioName, arm, seed })));
    } else {
      armRuns = [];
      for (const arm of ARMS) {
        armRuns.push(await runSingle({ mode: 'simulated', scenarioName, arm, seed }));
      }
    }

    const runsByArm = {};
    for (const row of armRuns) {
      runsByArm[row.arm] = row;
      if (!row.checks.passed) allRunsPassed = false;
      printJson(row);
    }

    const spec = buildScenario(scenarioName, seed, 'simulated');
    const assertions = spec.compareAssertions(runsByArm);
    const scenarioAssertionsPassed = assertions.every(item => item.pass);
    if (!scenarioAssertionsPassed) allAssertionsPassed = false;

    comparison[scenarioName] = {
      ...Object.fromEntries(ARMS.map(arm => [arm, {
        wallMs: runsByArm[arm].wallMs,
        llmOverlapMs: runsByArm[arm].scheduling.llmOverlapMs,
        nonModelMs: runsByArm[arm].scheduling.nonModelMs,
        modelRequests: runsByArm[arm].modelRequests,
        toolExecutions: runsByArm[arm].toolExecutions,
        peakConcurrency: runsByArm[arm].peakConcurrency,
        lateDeliveries: runsByArm[arm].scheduling.lateDeliveries,
        waitCalls: runsByArm[arm].scheduling.waitCalls,
        secondRequestAtMs: runsByArm[arm].scheduling.secondRequestAtMs,
        overlapCount: runsByArm[arm].scheduling.overlapCount,
        mode: runsByArm[arm].schedulingMode,
        controlTool: runsByArm[arm].controlTool,
        dynamicNotices: runsByArm[arm].dynamicNotices,
        fixedInputTokens: runsByArm[arm].fixedInputTokens,
        proseV5Tokens: runsByArm[arm].prose?.v5.totalTokens ?? null,
        proseV4Tokens: runsByArm[arm].prose?.v4.totalTokens ?? null,
        proseReductionPct: runsByArm[arm].prose === null
          ? null
          : runsByArm[arm].prose.reductionPct[runsByArm[arm].schedulingMode],
        noticeKinds: runsByArm[arm].noticeKinds,
        queueFields: runsByArm[arm].queueFields,
        passed: runsByArm[arm].checks.passed,
      }])),
      assertions,
      allPassed: ARMS.every(arm => runsByArm[arm].checks.passed) && scenarioAssertionsPassed,
    };
  }

  const summary = {
    kind: 'summary',
    mode: 'simulated',
    seed,
    scenarios: selected,
    comparison,
    allRunsPassed,
    allAssertionsPassed,
    passed: allRunsPassed && allAssertionsPassed,
  };
  printJson(summary);
  if (!summary.passed) process.exitCode = 1;
}

// ---------------------------------------------------------------------------
// Offline Self-Test
// ---------------------------------------------------------------------------

async function selfTest() {
  // The prose-tax checks measure the built SDK's guidance and its legacy v4
  // projection path, so the modules must be loaded before any of them runs.
  await loadSdk();
  // 1. CLI parsing checks
  assert.equal(parseCli(['--help']).action, 'help');
  assert.equal(parseCli(['--self-test']).action, 'self-test');
  assert.deepEqual(parseCli(['--mode', 'simulated']), { action: 'simulated', mode: 'simulated', scenario: 'all', seed: DEFAULT_SEED });
  assert.equal(parseCli(['--mode', 'live', '--scenario', 'investigation', '--arm', 'async8', '--seed', '77001']).arm, 'async8');
  assert.equal(parseCli(['--mode', 'live', '--scenario', 'serial', '--arm', 'async8-overlap', '--seed', '1']).arm, 'async8-overlap');
  for (const bad of [
    [],
    ['--mode', 'invalid'],
    ['--mode', 'simulated', '--arm', 'react'],
    ['--mode', 'live', '--scenario', 'all', '--arm', 'batch', '--seed', '1'],
    ['--mode', 'live', '--scenario', 'serial', '--arm', 'batch'],
    ['--mode', 'live', '--scenario', 'serial', '--arm', 'p2', '--seed', '1'],
    ['--help', '--self-test'],
    ['--mode', 'simulated', '--seed', '1', '--seed', '2'],
  ]) {
    assert.throws(() => parseCli(bad), `expected CLI error for ${JSON.stringify(bad)}`);
  }

  // 2. Fixture determinism & seed sensitivity across all scenarios
  for (const name of SCENARIOS) {
    const a1 = buildScenario(name, 61001, 'simulated');
    const a2 = buildScenario(name, 61001, 'simulated');
    const b = buildScenario(name, 61002, 'simulated');
    assert.deepEqual(a1.fixture, a2.fixture, `${name}: same seed must produce identical fixture`);
    assert.notDeepEqual(a1.fixture.records, b.fixture.records, `${name}: different seeds must differ`);
    const allEvs = Object.values(a1.fixture.records).map(r => r.evidence);
    assert.equal(new Set(allEvs).size, allEvs.length, `${name}: evidence codes must be unique`);

    // 3. Strict fairness between batch, control and overlap
    assert.equal(instructionsForArm(a1, 'batch'), instructionsForArm(a1, 'async8'), `${name}: batch and async8 instructions must match`);
    assert.equal(instructionsForArm(a1, 'batch'), instructionsForArm(a1, 'async8-overlap'), `${name}: batch and overlap instructions must match`);
    assert.notEqual(instructionsForArm(a1, 'react'), instructionsForArm(a1, 'batch'), `${name}: react must append single-action note`);
    assert.deepEqual(
      a1.tools.map(({ name: n, description, parameters }) => ({ name: n, description, parameters })),
      a2.tools.map(({ name: n, description, parameters }) => ({ name: n, description, parameters })),
      `${name}: tool definitions must be identical`,
    );
  }

  // 4. Strict de-checklisted check on `investigation` prompt and instructions
  const inv = buildScenario('investigation', 61001, 'live');
  const invSurface = `${inv.baseInstructions}\n${inv.prompt}`;
  const forbiddenInInvestigationPrompt = [
    // Tool names
    'query_telemetry', 'inspect_trace', 'query_change_events', 'run_partner_audit',
    // Source / parameter enum values
    'overview', 'cohort_breakdown', 'error_samples', 'infra_summary',
    'deployments', 'policy_diff', 'rollback_audit', 'apac_carrier', 'global_settlement',
    // Hidden domain answers / refs
    'APAC express', 'wh-apac-01', 'wh-apac-02', 'inventory-allocator',
    'inventory_reservation_rejected', 'fulfill-api', 'v4.18', 'EU standard', 'shipping-partner',
    inv.fixture.traceId, inv.fixture.policyRef, inv.fixture.rollbackRef,
    ...Object.values(inv.fixture.records).map(r => r.evidence),
  ];
  for (const token of forbiddenInInvestigationPrompt) {
    assert.ok(!invSurface.includes(token), `investigation prompt/instructions must not contain checklist or secret token: ${token}`);
  }
  assert.ok(inv.prompt.includes('14:10–14:25') && inv.prompt.includes('/fulfill/confirm') && inv.prompt.includes('11.8%'));

  // 5. Grader positive & negative tests (fabricated evidence, undelivered refs, wrong conclusions)
  {
    const spec = buildScenario('investigation', 61001, 'simulated');
    const businessTools = new Set(spec.tools.map(t => t.name));
    const toolMap = new Map(spec.tools.map(t => [t.name, t]));
    const { records, traceId, policyRef, rollbackRef } = spec.fixture;

    // Build synthetic valid trace where causal chain + deployments were properly disclosed & delivered
    const events = [];
    const emit = (kind, fields) => events.push({ kind, seq: events.length, ms: events.length * 10, ...fields });
    const messages = [];
    let attempt = 0;
    const doStep = (toolName, args, key) => {
      emit('model-send', { attempt: ++attempt, ...summaryOfSend({ model: 'm', maxOutputTokens: 1000, messages, tools: spec.tools }, businessTools, spec.knownRefs) });
      emit('sse-confirmed', { attempt });
      const call = { id: `c-${attempt}`, name: toolName, arguments: JSON.stringify(args) };
      emit('model-reply', { attempt, stop: 'tools', text: '', calls: [call] });
      emit('model-end', { attempt });
      const refCheck = checkStrictRef(toolName, args, indexTrace(events, businessTools), records, spec.dependencies, toolMap.get(toolName).keyOf);
      assert.equal(refCheck, null, `expected valid ref check for ${key}`);
      const callRef = `ref-${attempt}`;
      const value = records[key];
      emit('tool-start', { execution: attempt, callRef, tool: toolName, key, label: key, args, plannedMs: 10 });
      emit('tool-end', { execution: attempt, callRef, tool: toolName, key, label: key, args, plannedMs: 10, value });
      messages.push(
        { role: 'assistant', toolCalls: [{ ...call, callRef }] },
        { role: 'tool', callId: call.id, content: JSON.stringify(value) },
      );
    };

    // Before disclosure, inspect_trace(traceId) MUST be rejected by checkStrictRef
    assert.equal(
      checkStrictRef('inspect_trace', { traceId }, indexTrace(events, businessTools), records, spec.dependencies, toolMap.get('inspect_trace').keyOf),
      'invalid-ref',
    );
    doStep('query_telemetry', { scope: 'error_samples' }, 'error_samples');
    doStep('inspect_trace', { traceId }, 'inspect_trace');
    doStep('query_change_events', { target: 'policy_diff', ref: policyRef }, 'policy_diff');
    doStep('query_change_events', { target: 'rollback_audit', ref: rollbackRef }, 'rollback_audit');
    doStep('query_change_events', { target: 'deployments' }, 'deployments');

    // Wrong ref rejected
    assert.equal(
      checkStrictRef('query_change_events', { target: 'policy_diff', ref: 'pol-wrong' }, indexTrace(events, businessTools), records, spec.dependencies, toolMap.get('query_change_events').keyOf),
      'invalid-ref',
    );

    emit('model-send', { attempt: ++attempt, ...summaryOfSend({ model: 'm', maxOutputTokens: 1000, messages, tools: spec.tools }, businessTools, spec.knownRefs) });
    emit('sse-confirmed', { attempt });

    const validAnswer = {
      scope: { cohort: 'APAC express', window: 'UTC 14:10–14:25', symptom: '/fulfill/confirm 502 rate 11.8%' },
      rootCause: { component: 'inventory-allocator', change: 'fallback.warehouse changed to wh-apac-02' },
      mechanism: { expected: 'wh-apac-01', observed: 'wh-apac-02', state: 'disabled', httpStatus: 502, path: 'gateway mapped inventory_reservation_rejected to 502' },
      ruledOut: [{ candidate: 'fulfill-api v4.18 canary', reason: 'EU standard only, APAC express on v4.17' }],
      mitigation: { action: 'Reverted policy to wh-apac-01', observed: 'APAC express recovered from 58.4% to 0.5%' },
      evidence: ['error_samples', 'inspect_trace', 'policy_diff', 'rollback_audit', 'deployments'].map(k => records[k].evidence),
    };

    const gradeCandidate = (candidate, customEvents = events) => {
      const text = JSON.stringify(candidate);
      const fullEvents = [...customEvents, { kind: 'model-reply', seq: customEvents.length, ms: customEvents.length * 10, attempt, stop: 'stop', text, calls: [] }];
      return spec.grade({ status: 'completed', output: text }, indexTrace(fullEvents, businessTools), spec.fixture, 'batch', toolMap);
    };

    const okRes = gradeCandidate(validAnswer);
    assert.equal(okRes.processOk, true);
    assert.equal(okRes.conclusionOk, true);

    // Reject fabricated evidence code
    assert.equal(gradeCandidate({ ...validAnswer, evidence: [...validAnswer.evidence, 'fake-00000'] }).conclusionOk, false);
    // Reject real-but-unread evidence code (apac_carrier was NOT read in this synthetic trace!)
    assert.equal(gradeCandidate({ ...validAnswer, evidence: [...validAnswer.evidence, records.apac_carrier.evidence] }).conclusionOk, false);
    // Reject missing causal chain evidence
    assert.equal(gradeCandidate({ ...validAnswer, evidence: validAnswer.evidence.slice(1) }).conclusionOk, false);
    // Reject swapped expected/observed warehouse
    assert.equal(gradeCandidate({ ...validAnswer, mechanism: { ...validAnswer.mechanism, expected: 'wh-apac-02', observed: 'wh-apac-01' } }).conclusionOk, false);
    // Reject wrong root cause
    assert.equal(gradeCandidate({ ...validAnswer, rootCause: { component: 'fulfill-api', change: 'v4.18 canary' } }).conclusionOk, false);
  }

  // 6. ReAct single-call enforcement & rawCalls/droppedCallCount audit check
  {
    const calls = [
      { id: 'c1', name: 'check_region', arguments: '{"region":"r1"}' },
      { id: 'c2', name: 'check_region', arguments: '{"region":"r2"}' },
      { id: 'c3', name: 'check_region', arguments: '{"region":"r3"}' },
    ];
    const rawResult = { type: 'result', stop: 'tools', text: '', toolCalls: calls, usage: { input: 10, output: 5 }, finalFields: ['input', 'output'] };
    const fakeAdapter = {
      async *stream(req) {
        req.onTransportConfirmed?.();
        yield rawResult;
      },
    };
    const observed = [];
    const trace = (kind, data) => observed.push({ kind, seq: observed.length, ms: observed.length, ...data });
    const proto = observedProtocol(fakeAdapter, 'react', new Set(['check_region']), [], trace);
    const out = await Array.fromAsync(proto.stream({ payload: { messages: [], tools: [] } }));
    assert.equal(out[0].toolCalls.length, 1);
    const reply = observed.find(e => e.kind === 'model-reply');
    assert.equal(reply.droppedCallCount, 2);
    assert.equal(reply.rawCalls.length, 3);
    assert.equal(reply.calls.length, 1);
  }

  // 7. Simulated theoretical assertions evaluator self-check
  {
    const tier = { controlTool: true, queueFields: true, fixedInputTokens: 500, dynamicNotices: 1 };
    const overlapTier = { controlTool: false, queueFields: false, fixedInputTokens: 300, dynamicNotices: 1 };
    const hetSpec = buildScenario('heterogeneous', 61001, 'simulated');
    const goodRuns = {
      react: { wallMs: 6300, modelRequests: 6, scheduling: { overlapCount: 0, overlapSources: [], waitCalls: 0, lateDeliveries: 0 } },
      batch: { wallMs: 5300, modelRequests: 4, scheduling: { overlapCount: 0, overlapSources: [], waitCalls: 0, lateDeliveries: 0 } },
      async8: { wallMs: 4450, modelRequests: 5, ...tier, scheduling: { overlapCount: 2, overlapSources: ['warehouse_trace', 'carrier_hop'], waitCalls: 0, lateDeliveries: 1 } },
      'async8-overlap': { wallMs: 4460, modelRequests: 5, ...overlapTier, scheduling: { overlapCount: 2, overlapSources: ['warehouse_trace', 'carrier_hop'], waitCalls: 0, lateDeliveries: 1, controlErrors: 0 } },
    };
    assert.ok(hetSpec.compareAssertions(goodRuns).every(a => a.pass));
    const badRuns = { ...goodRuns, async8: { ...goodRuns.async8, wallMs: 5200, scheduling: { ...goodRuns.async8.scheduling, overlapCount: 1 } } };
    assert.ok(hetSpec.compareAssertions(badRuns).some(a => !a.pass));

    const slowSpec = buildScenario('all-slow', 61001, 'simulated');
    const slowScheduling = { lateDeliveries: 0, secondRequestAtMs: 16260 };
    assert.ok(slowSpec.compareAssertions({
      react: { modelRequests: 3 },
      batch: { modelRequests: 2 },
      async8: { modelRequests: 2, ...tier, scheduling: slowScheduling },
      'async8-overlap': { modelRequests: 2, ...overlapTier, dynamicNotices: 0, scheduling: slowScheduling },
    }).every(a => a.pass));
    assert.ok(slowSpec.compareAssertions({
      react: { modelRequests: 4 },
      batch: { modelRequests: 3 },
      async8: { modelRequests: 3, ...tier, scheduling: { lateDeliveries: 1, secondRequestAtMs: 15005 } },
      'async8-overlap': {
        modelRequests: 3,
        controlTool: true,
        queueFields: true,
        fixedInputTokens: 800,
        dynamicNotices: 2,
        scheduling: { lateDeliveries: 1, secondRequestAtMs: 15005 },
      },
    }).every(a => !a.pass));
  }

  // 8. Tier face: a control snapshot on every attempt has no clean round, an
  // overlap arm that publishes the control tool is the wrong tier, and the
  // notice requirement follows observed handback activity, not a scenario name.
  {
    const send = ({ control, queue, notices, snapshot = null }) => ({
      send: {
        snapshot,
        noticeKinds: notices,
        face: {
          businessToolCount: 1,
          expectedBusinessToolCount: 1,
          control,
          queueRanges: [queue ? [1, 8] : null],
          forceSerialTypes: [queue ? 'boolean' : null],
          staticPrefix: true,
          lateResults: false,
        },
      },
    });
    const cleanControl = send({ control: true, queue: true, notices: [] });
    const snapshotControl = send({
      control: true, queue: true, notices: ['snapshot'], snapshot: '<tasks view="snapshot" concurrency_limit="8" running_count="1" queued_count="0"/>',
    });
    const cleanOverlap = send({ control: false, queue: false, notices: [] });
    const activeOverlap = send({ control: false, queue: false, notices: ['active'] });
    assert.equal(schedulingFaceMatched('async8', [cleanControl, cleanControl], false), true, 'a fully clean control run is a match without observed handback activity');
    assert.equal(schedulingFaceMatched('async8', [cleanControl, cleanControl], true), false, 'requiring the in-flight grammar must fail a run that never handed back mid-tool');
    assert.equal(schedulingFaceMatched('async8', [cleanControl, snapshotControl], true), true);
    assert.equal(schedulingFaceMatched('async8', [snapshotControl, snapshotControl], true), false, 'control snapshot on every attempt must fail the clean-round rule');
    assert.equal(schedulingFaceMatched('async8-overlap', [cleanOverlap, activeOverlap], true), true);
    assert.equal(
      schedulingFaceMatched('async8-overlap', [send({ control: true, queue: false, notices: [] }), activeOverlap], false),
      false,
      'a control tool on the overlap arm must fail faceMatched',
    );
    assert.equal(schedulingFaceMatched('async8-overlap', [cleanOverlap, send({ control: false, queue: false, notices: ['snapshot'] })], false), false);
  }

  // 9. Prose tax: pure offline negative checks. A fabricated v5 control
  // payload carrying the removed v4 wordings must fail the control reduction
  // bound, and an overlap payload publishing queue_id must fail the overlap
  // structural face check.
  {
    const limit = 8;
    const { schedulingGuidance } = await loadSdk();
    const legacyEntries = {
      queue_id: { type: 'integer', minimum: 1, maximum: limit, description: V4_QUEUE_ID_DESCRIPTION(limit) },
      force_serial: { type: 'boolean', description: V4_FORCE_SERIAL_DESCRIPTION },
    };
    const objectTool = () => ({
      name: 'check_region',
      description: '独立检查单个区域的状态。',
      parameters: { type: 'object', properties: { region: { type: 'string' } }, required: ['region'], additionalProperties: false },
    });
    const withStaticPrefix = mode => [
      { role: 'system', content: `巡检指令\n\n${schedulingGuidance(limit, mode)}` },
      { role: 'user', content: 'go' },
    ];

    const fabricatedTools = ['check_region', 'fetch_metrics', 'inspect_logs'].map(name => {
      const t = objectTool();
      t.name = name;
      t.parameters.properties = { region: { type: 'string' }, ...legacyEntries };
      return t;
    });
    const fabricatedControl = { model: 'm', maxOutputTokens: 1000, messages: withStaticPrefix('control'), tools: fabricatedTools };
    const prose = proseDecomposition(fabricatedControl, limit, 'control');
    assert.ok(prose.v5.labelTokens > 0, 'the fabricated payload must carry measurable per-tool label prose');
    assert.equal(prose.v4.labelTokens, 0, 'the frozen v4 wordings must replace the fabricated entries byte for byte');
    assert.ok(prose.reductionPct.control < PROSE_REDUCTION_BOUNDS.control, 'the old wordings must fail the control reduction bound');
    assert.equal(proseReductionBoundMet('control', prose), false);

    const overlapTool = objectTool();
    overlapTool.parameters.properties = { region: { type: 'string' }, queue_id: { type: 'integer', minimum: 1, maximum: limit } };
    const overlapPayload = { model: 'm', maxOutputTokens: 1000, messages: withStaticPrefix('overlap'), tools: [overlapTool] };
    const overlapSummary = summaryOfSend(overlapPayload, new Set(['check_region']), [], 'overlap', limit);
    assert.equal(overlapSummary.face.staticPrefix, true, 'the fabricated overlap payload must carry the static prefix so only the queue field fails');
    assert.equal(
      schedulingFaceMatched('async8-overlap', [{ send: overlapSummary }], false),
      false,
      'an overlap payload publishing queue_id must fail the overlap structural check',
    );
  }

  // 10. ACK recognition (control + compact overlap) and sweep-line overlap metrics.
  {
    assert.equal(isAckBody({ status: 'running', taskId: { batch_ref: 'b', call_id: 'c' }, queue_id: 1 }), true);
    assert.equal(isAckBody({ status: 'queued', taskId: { batch_ref: 'b', call_id: 'c' } }), true);
    assert.equal(isAckBody({ status: 'running' }), true);
    assert.equal(isAckBody({ status: 'queued' }), true);
    assert.equal(isAckBody({ status: 'running', evidence: 'E1' }), false);
    assert.equal(isAckBody({ status: 'succeeded' }), false);
    assert.equal(intervalUnionMs([[0, 100], [50, 200], [300, 400]]), 300);
    assert.equal(intervalOverlapMs([[0, 100], [200, 500]], [[150, 350], [300, 450]]), 250);
  }

  console.log('Self-test passed (CLI, seed determinism, batch/async8/overlap fairness, de-checklisted investigation prompt, strict ref/evidence grading, ReAct truncation audit, assertion checks, tier face, prose-tax bounds).');
}

// ---------------------------------------------------------------------------
// Entry Point
// ---------------------------------------------------------------------------

let cli;
try {
  cli = parseCli(process.argv.slice(2));
} catch (error) {
  console.error(`${error.message} Use --help for valid options.`);
  process.exitCode = 2;
}

if (cli?.action === 'help') {
  console.log(HELP);
} else if (cli?.action === 'self-test') {
  await selfTest();
} else if (cli?.action === 'simulated') {
  await runSimulatedSuite(cli);
} else if (cli?.action === 'live') {
  const row = await runSingle({
    mode: 'live',
    scenarioName: cli.scenario,
    arm: cli.arm,
    seed: cli.seed,
    model: cli.model,
    endpoint: cli.endpoint,
  });
  printJson(row, process.env.SOLARIS_REAL_KEY);
  if (!row.checks.passed) process.exitCode = 1;
}
