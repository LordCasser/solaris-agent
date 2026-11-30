/** Paired live annotation probe. One invocation records one arm. */
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual, parseArgs } from 'node:util';

const ENDPOINT = 'http://127.0.0.1:3425/v1';
const WIRE_MODEL = 'zcode/GLM-5.3-Flash';
const MODEL = 'magpie/glm-5.3-flash';
const CONTEXT_TOKENS = 32768;
const MAX_OUTPUT_TOKENS = 8192;
const LIMITS = { maxConcurrentTools: 8, maxModelCalls: 12, maxToolCalls: 40, timeoutMs: 180_000 };
const SLOTS = LIMITS.maxConcurrentTools;
const INITIAL = 'read_support_case';
const REVIEW = 'read_payment_ledger';
const PAIR_ORDERS = { 1: 'AB', 2: 'BA' };
const ARM_CODES = { batch: 'A', p2: 'B', react: 'A', async8: 'B' };
const STEP_LIMITS = { maxModelCalls: 36, maxToolCalls: 40, timeoutMs: 900_000 };
const RECEIPT_NOTE = /^SDK tool receipt errors \(one-based \[batch, receipt\] pairs\) (\[[^\n]+\])\. Count only assistant messages with tool calls as batches\.$/m;
const INSTRUCTIONS = '你负责调查售后工单并标注处理状态。以实际读取的记录为依据，按用户给定的规则和格式交付。';
const LABELS = ['已退款', '待退款', '换货处理中', '无需退款', '待复核'];

// The service desk records its current decision and either its own settlement trace or a ledger referral.
const SUPPORT_CASES = [
  { id: 'S01', ms: 26_000, decision: 'refund_approved', approved: 12800, posted: 7800,
    note: '补寄失败后获批全款退回。客服在电话中说已经退完，工单只核到一笔首款。' },
  { id: 'S02', ms: 460, decision: 'refund_approved', approved: 12900,
    note: '客户拆为两笔付款，说只看到一笔通知。客服登记了跨渠道清算转介。' },
  { id: 'S03', ms: 1150, decision: 'refund_denied',
    note: '首位客服曾建议全退。复审确认商品序列号与退回件不符，驳回本次退赔。' },
  { id: 'S04', ms: 820, decision: 'refund_approved', approved: 8500,
    note: '退货已签收。自动短信称退款已发起，分笔状态转财务核对。' },
  { id: 'S05', ms: 590, decision: 'exchange_accepted',
    note: '客户先问能否退款，随后改选同款换货。仓库已分配配件，补发仍在备货。' },
  { id: 'S06', ms: 680, decision: 'refund_approved', approved: 3800,
    note: '订单改价后同意补差。银行回执显示已受理，工单转清算账本确认实际资金。' },
  { id: 'S07', ms: 2300, inaccessible: true },
  { id: 'S08', ms: 7800, decision: 'refund_approved', approved: 31900, posted: 31900,
    note: '客户留言仍未收到退款提醒。服务台次日已核原付款账户入账，全款一笔。' },
  { id: 'S09', ms: 9500, decision: 'refund_approved', approved: 19900,
    note: '网关重试一次，服务台没有资金流水明细，只登记了财务核对票。' },
  { id: 'S10', ms: 1120, decision: 'refund_withdrawn',
    note: '最初登记退货退费。客户发现包裹由前台代签，主动撤回并确认结案。' },
  { id: 'S11', ms: 420, decision: 'refund_approved', approved: 7500,
    note: '礼盒破损获批部分退款。原支付通道切换，客服以账本过账记录为准。' },
  { id: 'S12', ms: 990, decision: 'refund_approved', approved: 2400, posted: 0,
    note: '客服已批少发商品的分摊金额，原路退款指令留待次日付款窗口。' },
  { id: 'S13', ms: 650, decision: 'exchange_accepted',
    note: '旧工单曾要求退费。新工单同意调换尺码，退回件已验收，补发尚未出库。' },
  { id: 'S14', ms: 520, decision: 'refund_approved', approved: 16700,
    note: '付款人换卡，客户称一笔旧卡退款已到。工单仅录入核对票。' },
  { id: 'S15', ms: 610, decision: 'refund_approved', approved: 6400, posted: 6400,
    note: '订单总价 259 元，破损一件获批退 64 元，服务台核对 64 元已原路入账。' },
  { id: 'S16', ms: 12_500, decision: 'exchange_accepted',
    note: '缺件补发改为整套换货，客户确认差价为零。仓库生成换货单，等待出库。' },
];

// The reconciliation ledger has its own transaction states. Only posted movements count.
const PAYMENT_LEDGER = {
  S02: { ms: 720, entries: [['posted', 4500], ['reversed', 8400], ['posted', 8400]] },
  S04: { ms: 1150, entries: [['processing', 6500], ['posted', 2000]] },
  S06: { ms: 1400, entries: [['processing', 3800]] },
  S09: { ms: 630, entries: [['reversed', 19900], ['posted', 19900]] },
  S11: { ms: 1750, entries: [['posted', 4000], ['posted', 3500]] },
  S14: { ms: 980, entries: [['posted', 12000], ['reversed', 4700], ['processing', 4700]] },
};

const CASE_IDS = SUPPORT_CASES.map(row => row.id);
const TASK_HEADER = `调查下列 ${CASE_IDS.length} 条售后工单，为每条填写处理标签和实际证据短码。
工单顺序为 ${CASE_IDS.join('、')}。`;
const BATCH_PROCEDURE = `第一条回复只提交一批恰好 ${CASE_IDS.length} 个工具调用。按上述顺序对每个工单各调用一次 ${INITIAL}，每次只传一个 case_id。所有初查相互独立，请一次并发提交，使用工具的默认执行方式。收到材料后再定标签。
若初查返回 ticket，立即用该工单的 case_id 和原样 ticket 调用一次 ${REVIEW}。有几张新票据就同时提交几项核对，其他工单还在查询也可以继续。每条只初查一次，持票者也只核对一次。查询仍排队或运行时，等原查询结果，必要时使用当前提供的等待工具。等所有必需记录都有结果后再交付。`;
const OBSERVATION_PROCEDURE = `对每个工单各调用一次 ${INITIAL}。取得 ticket 的工单，用其 case_id 和原样 ticket 各调用一次 ${REVIEW}。收齐必需记录后交付。`;
const LABEL_RULES = `按工单最新的 decision 和实际资金记录定标签。note 中的口头说法、旧处理和通知可提供背景。退款审批通过（refund_approved）时，以 approved_cents 为应退金额。有 ticket 必须查清算账本，只加总 status 为 posted 的 amount_cents；其余退款单使用工单自己的 posted_cents。已到账金额达到应退金额用「已退款」，部分到账或零到账用「待退款」。已受理且正在履行的换货（exchange_accepted）用「换货处理中」。本次退赔驳回（refund_denied）或客户撤回（refund_withdrawn）用「无需退款」。如果初查回执被标为失败且没有拿到工单记录，保留该工单为「待复核」。
最终只返回一个 JSON 数组，每个工单恰好一个对象，字段为 case_id、label、evidence。evidence 是该工单实际返回的 evidence_code 数组。只用初查时给初查短码，查过账本时按初查、账本顺序给两个短码。明确拒绝且未取得记录时给空数组；错误码和票据不能作证据短码。`;

const HELP = `Usage (from typescript/):
  node scripts/probe-annotation-scheduling.mjs --pair 1 --arm batch --seed 53101 --order AB
  node scripts/probe-annotation-scheduling.mjs --pair 1 --arm p2    --seed 53101 --order AB
  node scripts/probe-annotation-scheduling.mjs --pair 2 --arm p2    --seed 53102 --order BA
  node scripts/probe-annotation-scheduling.mjs --pair 2 --arm batch --seed 53102 --order BA
  For the single-action ReAct comparison, use react (A) and async8 (B).
  With either of these arms, --unprompted lets the model choose its own batch size.
  Add --plan to print the fixture and arm configuration without loading the SDK.
  Use --self-test for offline fixture and scoring checks, or --help for this message.
  Run each pair in the specified order, keeping its seed fixed. A=batch, B=p2.
  Live runs use ../dist and appendable JSONL on stdout. SOLARIS_REAL_KEY supplies the credential.
`;

function parseCli(args) {
  const { values, tokens } = parseArgs({ args, tokens: true, options: {
    help: { type: 'boolean' }, 'self-test': { type: 'boolean' }, plan: { type: 'boolean' }, unprompted: { type: 'boolean' },
    pair: { type: 'string' }, arm: { type: 'string' }, seed: { type: 'string' }, order: { type: 'string' },
  } });
  if (new Set(tokens.map(token => token.name)).size !== tokens.length) throw new Error('Pass each option once.');
  if (values.help || values['self-test']) {
    if (tokens.length !== 1) throw new Error('Use --help or --self-test on its own.');
    return { mode: values.help ? 'help' : 'self-test' };
  }
  const { pair, arm, seed, order } = values;
  if (!Object.hasOwn(PAIR_ORDERS, pair)) throw new Error('--pair must be 1 or 2.');
  if (!Object.hasOwn(ARM_CODES, arm)) throw new Error('--arm must be batch, p2, react or async8.');
  if (!/^(0|[1-9]\d*)$/.test(seed ?? '') || Number(seed) > 0xffffffff) throw new Error('--seed must be an unsigned 32-bit integer.');
  if (order !== PAIR_ORDERS[pair]) throw new Error(`Pair ${pair} requires --order ${PAIR_ORDERS[pair]}.`);
  if (values.unprompted && arm !== 'react' && arm !== 'async8') throw new Error('--unprompted requires react or async8.');
  return { mode: values.plan ? 'plan' : 'live', pair: Number(pair), arm, seed: Number(seed), order,
    ...(values.unprompted ? { unprompted: true } : {}),
    armPosition: order.indexOf(ARM_CODES[arm]) + 1 };
}

function digest(value) {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex');
}

function fixture(seed) {
  return SUPPORT_CASES.map(row => {
    const { id, ms, decision, approved, posted, note, inaccessible } = row;
    const ledger = PAYMENT_LEDGER[id];
    const ticket = ledger && `TK-${digest([seed, id, 'ticket']).slice(0, 16)}`;
    const support = inaccessible ? null : {
      case_id: id, source: 'support', note, decision,
      ...(approved === undefined ? {} : { approved_cents: approved }),
      ...(posted === undefined ? {} : { posted_cents: posted }),
      ...(ticket === undefined ? {} : { ticket }),
      evidence_code: `CS-${digest([seed, id, 'support']).slice(0, 10)}`,
    };
    const payment = ledger ? {
      case_id: id, source: 'ledger', entries: ledger.entries.map(([status, amount_cents]) => ({ status, amount_cents })),
      evidence_code: `LG-${digest([seed, id, 'ledger']).slice(0, 10)}`,
    } : null;
    return { id, initialMs: ms, reviewMs: ledger?.ms ?? null, support, payment,
      refusalCode: inaccessible ? `TX-${digest([seed, id, 'reference']).slice(0, 10)}` : null };
  });
}

function expectedAnnotation({ id, support, payment }) {
  let label;
  if (support === null) label = '待复核';
  else if (support.decision === 'exchange_accepted') label = '换货处理中';
  else if (support.decision === 'refund_denied' || support.decision === 'refund_withdrawn') label = '无需退款';
  else if (support.decision === 'refund_approved') {
    const posted = payment === null ? support.posted_cents : payment.entries
      .filter(entry => entry.status === 'posted').reduce((sum, entry) => sum + entry.amount_cents, 0);
    label = posted >= support.approved_cents ? '已退款' : '待退款';
  } else throw new Error(`Unknown decision for ${id}.`);
  const evidence = [support, payment].filter(Boolean).map(record => record.evidence_code);
  return { case_id: id, label, evidence };
}

function toolInputs() {
  const case_id = { type: 'string', enum: CASE_IDS };
  return [
    { name: INITIAL, description: '读取一条客服工单的最新售后决定、处理记录与证据短码。有财务转介时附核对票 ticket。',
      parameters: { type: 'object', properties: { case_id }, required: ['case_id'], additionalProperties: false } },
    { name: REVIEW, description: '查独立付款清算账本的一条工单，核对交易入账并返回账本证据短码。必须提供该工单初查原样返回的 ticket。',
      parameters: { type: 'object', properties: { case_id, ticket: { type: 'string' } }, required: ['case_id', 'ticket'], additionalProperties: false } },
  ];
}

function channelInput(arm, unprompted = false) {
  const channel = { name: 'annotation', version: '1', model: MODEL, instructions: INSTRUCTIONS,
    tools: [INITIAL, REVIEW], limits: LIMITS, sampling: { maxOutputTokens: MAX_OUTPUT_TOKENS } };
  if (arm === 'react' || arm === 'async8') {
    channel.limits = { ...STEP_LIMITS, maxConcurrentTools: arm === 'react' ? 1 : SLOTS };
    if (unprompted && arm === 'react') delete channel.limits.maxConcurrentTools;
    if (!unprompted) channel.instructions += arm === 'react'
      ? '\n本会话采用逐步 ReAct。每条工具回复只选择一个工具并对一条工单调用一次。收到这次工具的实际回执后，再自行选择下一步。完成全部取证后直接交付结果。'
      : '\n本会话使用八槽异步调度。首条工具回复把全部 16 个独立初查按工单顺序一并声明。拿到票据即可声明相关二查。';
  }
  if (arm === 'p2' || arm === 'async8') channel.toolScheduling = {};
  return channel;
}

function makePlan({ mode: _mode, ...cli }, items) {
  const singleActionComparison = cli.arm === 'react' || cli.arm === 'async8';
  const channel = channelInput(cli.arm, cli.unprompted);
  const common = {
    seed: cli.seed, endpoint: ENDPOINT, wireModel: WIRE_MODEL, contextTokens: singleActionComparison ? 65536 : CONTEXT_TOKENS,
    maxOutputTokens: MAX_OUTPUT_TOKENS, limits: singleActionComparison ? STEP_LIMITS : LIMITS, instructions: INSTRUCTIONS,
    prompt: [TASK_HEADER, singleActionComparison ? OBSERVATION_PROCEDURE : BATCH_PROCEDURE, LABEL_RULES].join('\n'), tools: toolInputs(),
  };
  const refusal = items.find(item => item.refusalCode !== null);
  return { ...cli, ...common, fixtureHash: digest({ ...common, items }), limits: channel.limits, instructions: channel.instructions,
    p1Enabled: false, p2Enabled: channel.toolScheduling !== undefined,
    initialMs: Object.fromEntries(items.map(item => [item.id, item.initialMs])),
    reviewMs: Object.fromEntries(items.filter(item => item.payment).map(item => [item.id, item.reviewMs])),
    plannedRefusal: { caseId: refusal.id, code: refusal.refusalCode }, expected: items.map(expectedAnnotation) };
}

function canReview(item, ticket, issued) {
  return item.payment !== null && issued.has(item.id) && ticket === item.support.ticket;
}

function errorInfo(error) {
  return { code: error?.code ?? error?.name ?? 'unknown-error', message: error?.message ?? String(error),
    ...(error?.details === undefined ? {} : { details: error.details }) };
}

function businessTools(items, { defineTool, ServiceError }, trace) {
  const cases = new Map(items.map(item => [item.id, item]));
  const issued = new Set();
  let execution = 0;
  return toolInputs().map(tool => defineTool({ ...tool,
    async execute(args, { callRef, signal }) {
      const item = cases.get(args.case_id);
      const isReview = tool.name === REVIEW;
      const plannedMs = isReview ? item.reviewMs ?? 0 : item.initialMs;
      const call = { tool: tool.name, execution: ++execution, callRef, args, plannedMs };
      trace('tool-start', call);
      try {
        if (isReview && !canReview(item, args.ticket, issued)) throw new ServiceError('case-ticket-rejected', 403, { case_id: item.id });
        await delay(plannedMs, undefined, { signal });
        if (!isReview && item.refusalCode !== null) throw new ServiceError(item.refusalCode, 403);
        if (!isReview && item.support.ticket !== undefined) issued.add(item.id);
        const value = isReview ? item.payment : item.support;
        trace('tool-end', { ...call, value });
        return value;
      } catch (error) {
        trace('tool-end', { ...call, error: errorInfo(error) });
        throw error;
      }
    },
  }));
}

function observedProtocol(sse, trace) {
  let attempt = 0;
  return { async *stream(request, signal) {
    const id = ++attempt;
    // Keep the actual SDK payload and the adapter's output. The credential never enters the trace.
    trace('model-send', { attempt: id, payload: request.payload });
    let receivedResult = false;
    let partialText = '';
    try {
      for await (const event of sse.stream({ ...request, onTransportConfirmed() {
        trace('sse-confirmed', { attempt: id });
        request.onTransportConfirmed?.();
      } }, signal)) {
        if (event.type === 'usage' || (event.type === 'result' && event.usage)) {
          trace('model-usage', { attempt: id, usage: event.usage, finalFields: event.finalFields ?? [] });
        }
        if (event.type === 'delta' && event.kind === 'text') partialText += event.text;
        if (event.type === 'result') {
          receivedResult = true;
          trace('model-reply', { attempt: id, stop: event.stop, text: event.text, calls: event.toolCalls ?? [] });
        }
        yield event;
      }
    } catch (error) {
      trace('model-error', { attempt: id, error: errorInfo(error) });
      throw error;
    } finally {
      trace('model-end', { attempt: id, ...(receivedResult || partialText === '' ? {} : { partialText }) });
    }
  } };
}

function readJson(text) {
  if (typeof text !== 'string') return null;
  try { return JSON.parse(text); } catch { return null; }
}

function isObject(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** Extract business bodies from normal receipts, delayed P2 material and a single-target wait. */
function deliveredBodies(messages) {
  const bodies = [];
  const addBody = content => {
    const body = readJson(content);
    if (isObject(body)) bodies.push(body);
    const fromWait = readJson(body?.result?.content);
    if (isObject(fromWait)) bodies.push(fromWait);
  };
  for (const message of messages) {
    if (message.role === 'tool') addBody(message.content);
    if (message.role === 'user') {
      const data = readJson(message.content);
      if (data?.type !== 'tool_scheduling_results' || !Array.isArray(data.results)) continue;
      for (const result of data.results) addBody(result?.content);
    }
  }
  return bodies;
}

function faceOf(payload) {
  const tools = payload.tools ?? [];
  const fields = tools.map(tool => {
    const properties = tool.parameters?.properties ?? {};
    const queue = properties.queue_id;
    return { name: tool.name, queueId: queue === undefined ? null : [queue?.minimum ?? null, queue?.maximum ?? null],
      forceSerial: Object.hasOwn(properties, 'force_serial') ? properties.force_serial?.type ?? 'present' : null };
  });
  const system = payload.messages.filter(message => message.role === 'system');
  const snapshot = system.findLast(message => message.content.startsWith('<tasks view="snapshot"'))?.content;
  const unassigned = /\bunassigned_count="(\d+)"/.exec(snapshot ?? '');
  const queued = /\bqueued_count="(\d+)"/.exec(snapshot ?? '');
  return { control: tools.some(tool => tool.name === 'background_task'), fields,
    guidance: system.some(message => message.content.includes('Tool scheduling uses ')),
    backgroundNote: system.some(message => message.content.startsWith('Background tasks frozen with this request:')),
    snapshot: snapshot !== undefined, unassigned: Number(unassigned?.[1] ?? 0), queued: Number(queued?.[1] ?? 0),
    lateResults: payload.messages.some(message => message.role === 'user' && readJson(message.content)?.type === 'tool_scheduling_results') };
}

function tokenUsage(attempts) {
  return Object.fromEntries(['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning'].map(field => {
    const reported = attempts.filter(attempt => Object.hasOwn(attempt.usage, field));
    return [field, { observed: reported.length ? reported.reduce((sum, attempt) => sum + attempt.usage[field], 0) : null,
      reportedAttempts: reported.length, finalAttempts: reported.filter(attempt => attempt.finalFields.has(field)).length }];
  }));
}

function summarizeTrace(events, elapsedMs) {
  const attempts = new Map();
  const tools = new Map();
  const replies = [];
  let activeTools = 0, openSends = 0, peakTools = 0, peakSends = 0, sendsDuringTools = 0;
  for (const event of events) {
    const attempt = attempts.get(event.attempt);
    switch (event.kind) {
      case 'model-send':
        attempts.set(event.attempt, { send: event, face: faceOf(event.payload), bodies: deliveredBodies(event.payload.messages), usage: {}, finalFields: new Set() });
        peakSends = Math.max(peakSends, ++openSends);
        if (activeTools > 0) sendsDuringTools += 1;
        break;
      case 'sse-confirmed': attempt.confirmed = true; break;
      case 'model-usage':
        Object.assign(attempt.usage, event.usage);
        for (const field of event.finalFields) attempt.finalFields.add(field);
        break;
      case 'model-reply': replies.push(event); break;
      case 'model-end': openSends -= 1; break;
      case 'tool-start':
        tools.set(event.execution, { start: event });
        peakTools = Math.max(peakTools, ++activeTools);
        break;
      case 'tool-end':
        tools.get(event.execution).end = event;
        activeTools -= 1;
        break;
    }
  }
  const spans = [...tools.values()];
  const slotMs = spans.reduce((sum, { start, end }) => sum + (end?.ms ?? elapsedMs) - start.ms, 0);
  const hostWindowMs = spans.length ? Math.max(...spans.map(({ end }) => end?.ms ?? elapsedMs)) - spans[0].start.ms : 0;
  const calls = replies.flatMap(reply => reply.calls.map(call => ({ ...call, args: readJson(call.arguments), reply })));
  return { attempts, spans, replies, calls, peakTools, activeTools, peakSends, sendsDuringTools,
    slotMs, hostWindowMs, occupancy: hostWindowMs > 0 ? slotMs / (SLOTS * hostWindowMs) : null };
}

function answerRows(text) {
  if (typeof text !== 'string') return { format: null, rows: [] };
  const fence = /^```(?:json)?\s*([\s\S]*?)\s*```$/i.exec(text.trim());
  const value = readJson(fence?.[1] ?? text);
  return Array.isArray(value) ? { format: fence ? 'json-fence' : 'json', rows: value } : { format: null, rows: [] };
}

function gradeAnswerRow(rows, expected) {
  const matching = rows.filter(row => isObject(row) && row.case_id === expected.case_id);
  const [row] = matching;
  const annotated = matching.length === 1 && Object.keys(row).length === 3 && LABELS.includes(row.label)
    && Array.isArray(row.evidence) && row.evidence.every(code => typeof code === 'string' && code !== '');
  return { rows: matching.length, annotated, labelCorrect: matching.length === 1 && row.label === expected.label,
    evidenceCorrect: matching.length === 1 && Array.isArray(row.evidence) && row.evidence.length === expected.evidence.length
      && row.evidence.every((code, i) => code === expected.evidence[i]) };
}

function hasRecord(bodies, record) {
  return bodies.some(body => body.case_id === record.case_id && body.source === record.source && body.evidence_code === record.evidence_code
    && (record.ticket === undefined || body.ticket === record.ticket));
}

function toolBatches(messages) {
  const batches = [];
  for (const message of messages) {
    if (message.role === 'assistant' && message.toolCalls?.length) batches.push({ calls: message.toolCalls, receipts: [] });
    if (message.role === 'tool') batches.at(-1)?.receipts.push(message);
  }
  return batches;
}

function failureMarkers({ send, confirmed }, item, refused) {
  if (!confirmed || refused === undefined || refused.end.seq >= send.seq) return [];
  const marks = [];
  const messages = send.payload.messages;
  const refusalText = `${item.refusalCode}: ${item.refusalCode}`;
  const prefix = messages.find(message => message.role === 'system');
  const note = RECEIPT_NOTE.exec(prefix?.content ?? '');
  const pairs = readJson(note?.[1]);
  if (Array.isArray(pairs)) {
    const batches = toolBatches(messages);
    for (const pair of pairs) {
      if (!Array.isArray(pair) || pair.length !== 2 || !pair.every(index => Number.isSafeInteger(index) && index > 0)) continue;
      const [batch, position] = pair;
      const call = batches[batch - 1]?.calls[position - 1];
      const receipt = batches[batch - 1]?.receipts[position - 1];
      if (call?.name === INITIAL && readJson(call.arguments)?.case_id === item.id && receipt?.callId === call.id && receipt.content === refusalText
        && (call.callRef === undefined || call.callRef === refused.start.callRef)) {
        marks.push({ attempt: send.attempt, via: 'paired-receipt', callId: call.id, batch, position, marker: note[0], content: receipt.content });
      }
    }
  }
  for (const { role, content } of messages) {
    if (role !== 'user') continue;
    const data = readJson(content);
    if (data?.type !== 'tool_scheduling_results' || !Array.isArray(data.results)) continue;
    for (const entry of data.results) {
      if (entry?.call_ref !== refused.start.callRef || entry.is_error !== true) continue;
      const carrier = typeof entry.result_in === 'string' && data.results.find(result => result?.call_ref === entry.result_in);
      const carried = readJson(carrier?.content)?.result;
      if (entry.content === refusalText || (carried?.call_ref === entry.call_ref && carried.content === refusalText)) {
        marks.push({ attempt: send.attempt, via: 'late-result', entry });
      }
    }
  }
  return marks;
}

function liveEvidence(item, answerBodies, initial, review) {
  const contains = (record, spans) => spans.some(span => span.end?.value?.evidence_code === record.evidence_code)
    && hasRecord(answerBodies, record);
  return contains(item.support, initial) && (item.payment === null || contains(item.payment, review));
}

function caseScore(item, trace, rows, answerAttempt) {
  const initial = trace.spans.filter(span => span.start.tool === INITIAL && span.start.args.case_id === item.id);
  const review = trace.spans.filter(span => span.start.tool === REVIEW && span.start.args.case_id === item.id);
  const declared = trace.calls.filter(call => call.args?.case_id === item.id);
  const initialCalls = declared.filter(call => call.name === INITIAL);
  const reviewCalls = declared.filter(call => call.name === REVIEW);
  const initialEnd = initial[0]?.end;
  const reviewEnd = review[0]?.end;
  const reviewCall = reviewCalls[0];
  const parentAttempt = trace.attempts.get(reviewCall?.reply.attempt);
  const ticketUsedAfterDelivery = item.payment === null ? null : Boolean(reviewCall && parentAttempt?.confirmed && initialEnd
    && reviewCall.args.ticket === item.support.ticket && initialEnd.seq < parentAttempt.send.seq && hasRecord(parentAttempt.bodies, item.support));
  const expectedDenial = item.refusalCode !== null;
  const refused = expectedDenial ? initial.find(span => span.end?.error?.code === item.refusalCode) : undefined;
  const marks = expectedDenial ? [...trace.attempts.values()].flatMap(attempt => failureMarkers(attempt, item, refused)) : [];
  const answerBodies = answerAttempt?.confirmed ? answerAttempt.bodies : [];
  const observedEvidence = expectedDenial
    ? marks.some(mark => mark.attempt <= answerAttempt?.send.attempt)
    : liveEvidence(item, answerBodies, initial, review);
  const exactlyOnce = initialCalls.length === 1 && initial.length === 1 && (expectedDenial
    ? refused !== undefined : initialEnd?.value?.evidence_code === item.support.evidence_code)
    && (item.payment === null ? reviewCalls.length === 0 && review.length === 0
      : reviewCalls.length === 1 && review.length === 1 && reviewEnd?.value?.evidence_code === item.payment.evidence_code
        && ticketUsedAfterDelivery && review[0].start.seq > reviewCall.reply.seq);
  return { caseId: item.id, ...gradeAnswerRow(rows, expectedAnnotation(item)), observedEvidence, exactlyOnce, expectedDenial,
    ...(expectedDenial ? { denialObserved: refused !== undefined, failureMarkers: marks } : {}),
    initialDeclared: initialCalls.length, initialStarted: initial.length, initialSucceeded: initial.filter(span => span.end?.value).length,
    reviewDeclared: reviewCalls.length, reviewStarted: review.length, reviewSucceeded: review.filter(span => span.end?.value).length,
    ticketUsedAfterDelivery };
}

function gradeBusiness(result, trace, items, isP2) {
  const accepted = result?.status === 'completed';
  const answer = trace.replies.findLast(reply => reply.stop === 'stop' && (!accepted || reply.text === result.output));
  const { rows, format } = answerRows(accepted ? result.output : answer?.text);
  const answerAttempt = trace.attempts.get(answer?.attempt);
  const byCase = items.map(item => caseScore(item, trace, rows, answerAttempt));
  const extraRows = rows.filter(row => !isObject(row) || !CASE_IDS.includes(row.case_id)).length;
  const unexpectedCalls = trace.calls.filter(call => {
    if (call.name === INITIAL || call.name === REVIEW) return !CASE_IDS.includes(call.args?.case_id);
    return !isP2 || call.name !== 'background_task';
  }).map(call => ({ attempt: call.reply.attempt, id: call.id, name: call.name, arguments: call.arguments }));
  const count = predicate => byCase.filter(predicate).length;
  const total = items.length;
  const annotated = count(item => item.annotated);
  const fullyGrounded = count(item => item.annotated && item.labelCorrect && item.evidenceCorrect && item.observedEvidence);
  return { accepted, answerAttempt: answer?.attempt ?? null, answerFormat: format, extraRows, total, annotated,
    completionRate: annotated / total, labelsCorrect: count(item => item.labelCorrect),
    evidenceCodesCorrect: count(item => item.evidenceCorrect), groundedEvidenceCorrect: count(item => item.evidenceCorrect && item.observedEvidence),
    fullyGrounded, exactlyOnce: byCase.filter(item => !item.expectedDenial).every(item => item.exactlyOnce),
    refusal: byCase.find(item => item.expectedDenial), unexpectedCalls, byCase,
    pass: accepted && extraRows === 0 && unexpectedCalls.length === 0 && fullyGrounded === total && byCase.every(item => item.exactlyOnce) };
}

/** Match the first reply to its actual outbound assistant declaration and first role:tool receipts. */
function queuedFirstCalls(attempts, firstReply) {
  for (const { send } of attempts) {
    if (send.attempt <= firstReply.attempt) continue;
    const batch = toolBatches(send.payload.messages).find(({ calls }) => calls.length === firstReply.calls.length
      && calls.every((call, i) => call.id === firstReply.calls[i].id && call.arguments === firstReply.calls[i].arguments
        && call.name === firstReply.calls[i].name));
    if (batch === undefined) continue;
    const { receipts } = batch;
    return firstReply.calls.slice(SLOTS).flatMap((call, i) => {
      const receipt = receipts[i + SLOTS];
      const body = readJson(receipt?.content);
      return receipt?.callId === call.id && body?.status === 'queued' && !Object.hasOwn(body, 'queue_id')
        ? [{ callId: call.id, caseId: readJson(call.arguments).case_id, attempt: send.attempt, seq: send.seq }] : [];
    });
  }
  return [];
}

function gradeMechanism(trace, items, business, isP2) {
  const attempts = [...trace.attempts.values()];
  const faces = attempts.map(attempt => ({ attempt: attempt.send.attempt, ...attempt.face }));
  const noP2Fields = faces.length > 0 && faces.every(face => !face.control && !face.snapshot && !face.guidance && !face.lateResults
    && face.fields.every(field => field.queueId === null && field.forceSerial === null));
  const noP1Notes = faces.length > 0 && faces.every(face => !face.backgroundNote);
  const p2Faces = faces.length > 0 && faces.every(face => face.control && face.snapshot && face.guidance && [INITIAL, REVIEW].every(name => {
    const field = face.fields.find(tool => tool.name === name);
    return field?.queueId?.[0] === 1 && field.queueId[1] === SLOTS && field.forceSerial === 'boolean';
  }));
  const wireMatched = attempts.length > 0 && attempts.every(({ send }) => send.payload.model === WIRE_MODEL
    && send.payload.maxOutputTokens === MAX_OUTPUT_TOKENS);
  const first = trace.replies[0];
  const firstCalls = first?.calls ?? [];
  const ids = firstCalls.map(call => readJson(call.arguments)?.case_id);
  const exactFirstBatch = first?.stop === 'tools' && firstCalls.length === items.length && firstCalls.every((call, i) => {
    const args = readJson(call.arguments);
    return call.name === INITIAL && ids[i] === items[i].id && isObject(args) && Object.keys(args).length === 1;
  });
  const initialSpan = id => trace.spans.find(span => span.start.tool === INITIAL && span.start.args.case_id === id);
  const declaredInitial = firstCalls.flatMap((call, i) => call.name === INITIAL ? [initialSpan(ids[i])] : []);
  const head = declaredInitial.slice(0, SLOTS).filter(Boolean);
  const overflow = declaredInitial.slice(SLOTS).filter(Boolean);
  const headEnds = head.flatMap(span => span.end ? [span.end.seq] : []);
  const headSaturated = head.length === SLOTS && new Set(head).size === SLOTS
    && head.every(span => span.start.seq < Math.min(...headEnds));
  const rolling = overflow.filter(span => headEnds.some(seq => seq < span.start.seq)
    && head.some(earlier => earlier.start.seq < span.start.seq && (earlier.end?.seq ?? Infinity) > span.start.seq));
  const fixedGroupBarrier = headEnds.length === SLOTS && overflow.length > 0
    && overflow.every(span => span.start.seq > Math.max(...headEnds));
  const nextSend = attempts.find(attempt => attempt.send.attempt > first?.attempt)?.send;
  const initialClosedBeforeNextSend = Boolean(nextSend && exactFirstBatch && declaredInitial.every(span => span?.end?.seq < nextSend.seq));
  const queued = exactFirstBatch ? queuedFirstCalls(attempts, first) : [];
  const backfills = rolling.map(({ start }) => ({ caseId: start.args.case_id, ms: start.ms,
    queuedInEarlierAttempt: queued.find(mark => mark.caseId === start.args.case_id && mark.seq < start.seq)?.attempt ?? null }));
  const slowest = items.reduce((slow, item) => item.initialMs > slow.initialMs ? item : slow);
  const slow = initialSpan(slowest.id);
  const earlyReviewDeclarations = trace.calls.filter(call => call.name === REVIEW && slow?.start.seq < call.reply.seq && call.reply.seq < slow.end?.seq
    && business.byCase.find(item => item.caseId === call.args?.case_id)?.ticketUsedAfterDelivery);
  const earlyReviews = trace.spans.filter(span => span.start.tool === REVIEW && span.start.seq < slow?.end?.seq
    && earlyReviewDeclarations.some(call => call.args.case_id === span.start.args.case_id && call.reply.seq < span.start.seq));
  const failureMarkerDelivered = (business.refusal?.failureMarkers.length ?? 0) > 0;
  const common = wireMatched && exactFirstBatch && headSaturated && trace.peakTools === SLOTS
    && trace.activeTools === 0 && trace.peakSends === 1 && noP1Notes && failureMarkerDelivered;
  const baselinePass = common && noP2Fields && fixedGroupBarrier && initialClosedBeforeNextSend && trace.sendsDuringTools === 0
    && earlyReviews.length === 0;
  const p2Pass = common && p2Faces && backfills.some(fill => fill.queuedInEarlierAttempt !== null)
    && earlyReviews.length > 0 && trace.sendsDuringTools > 0;
  return { pass: isP2 ? p2Pass : baselinePass, exactFirstBatch, firstReplyAttempt: first?.attempt ?? null,
    firstReplyDeclarations: firstCalls.length, firstReplyInitialDeclarations: firstCalls.filter(call => call.name === INITIAL).length,
    firstReplyCaseOrder: ids, headSaturated, maxToolsInFlight: trace.peakTools, maxModelInFlight: trace.peakSends,
    toolsStillInFlight: trace.activeTools, sendsDuringTools: trace.sendsDuringTools,
    firstReplyOverflow: Math.max(0, firstCalls.length - SLOTS), queuedUnassigned: queued,
    maxSnapshotUnassigned: Math.max(0, ...faces.map(face => face.unassigned)), maxSnapshotQueued: Math.max(0, ...faces.map(face => face.queued)),
    rollingBackfill: backfills,
    fixedGroupBarrier, initialClosedBeforeNextSend,
    slowestInitial: { caseId: slowest.id, startedMs: slow?.start.ms ?? null, terminalMs: slow?.end?.ms ?? null },
    reviewDeclaredBeforeSlowestTerminal: earlyReviewDeclarations.map(call => ({ caseId: call.args.case_id, attempt: call.reply.attempt, ms: call.reply.ms })),
    reviewStartedBeforeSlowestTerminal: earlyReviews.length > 0,
    earlyReviews: earlyReviews.map(span => ({ caseId: span.start.args.case_id, ms: span.start.ms })),
    failureMarkerDelivered, noP1Notes, noP2Fields, p2Faces, wireMatched, faces };
}

/** Prove every ordinary action settled and its receipt was observed before the model chose again. */
function ordinaryMechanism(trace, singleAction) {
  const actions = trace.replies.filter(reply => reply.stop === 'tools');
  const steps = actions.map(reply => {
    const next = trace.attempts.get(reply.attempt + 1);
    const receipts = next?.send.payload.messages.slice(-reply.calls.length) ?? [];
    const spans = trace.spans.filter(({ start }) => start.seq > reply.seq && start.seq < next?.send.seq);
    const observed = next?.confirmed === true && spans.length === reply.calls.length && reply.calls.every((call, i) => {
      const span = spans[i];
      const observation = receipts[i];
      if (!span.end || span.end.seq >= next.send.seq || span.start.tool !== call.name
        || !isDeepStrictEqual(span.start.args, readJson(call.arguments))
        || observation?.role !== 'tool' || observation.callId !== call.id) return false;
      const receipt = readJson(observation.content);
      const error = span.end.error;
      if (error?.details) return isDeepStrictEqual(receipt, { error });
      if (error) return observation.content === `${error.code}: ${error.message}`;
      return isDeepStrictEqual(receipt, span.end.value);
    });
    return { attempt: reply.attempt, calls: reply.calls.length, observed };
  });
  const attempts = [...trace.attempts.values()];
  const ordinaryFace = attempts.length > 0 && attempts.every(({ face, send }) => send.payload.model === WIRE_MODEL
    && !face.control && !face.guidance && !face.snapshot && !face.backgroundNote && !face.lateResults
    && face.fields.every(field => field.queueId === null && field.forceSerial === null));
  const pass = steps.length > 0 && steps.every(step => step.observed && (!singleAction || step.calls === 1)) && ordinaryFace
    && trace.peakTools === 1 && trace.peakSends === 1 && trace.sendsDuringTools === 0 && trace.activeTools === 0;
  return { pass, steps, noP2Fields: ordinaryFace, maxToolsInFlight: trace.peakTools, sendsDuringTools: trace.sendsDuringTools,
    firstReplyDeclarations: trace.replies[0]?.calls.length ?? 0 };
}

/** Preserve the actual declaration, receipt and scheduling material from each outbound request. */
function traceForLog({ payload, ...event }) {
  if (event.kind !== 'model-send') return event;
  const { model, maxOutputTokens, messages } = payload;
  return { ...event, model, maxOutputTokens, messages: messages.flatMap(message => {
    const { role, content } = message;
    if (role === 'assistant' && message.toolCalls?.length) {
      return [{ role, toolCalls: message.toolCalls.map(({ id, name, arguments: args }) => ({ id, name, arguments: args })) }];
    }
    if (role === 'tool') return [{ role, callId: message.callId, content }];
    if (role === 'system') {
      if (content.startsWith('<tasks view="snapshot"')) return [{ role, content }];
      const note = RECEIPT_NOTE.exec(content);
      if (note) return [{ role, content: note[0] }];
    }
    if (role === 'user' && readJson(content)?.type === 'tool_scheduling_results') return [{ role, content }];
    return [];
  }) };
}

async function runLive(plan, items) {
  const startedAt = new Date().toISOString();
  const start = performance.now();
  const events = [];
  const trace = (kind, data) => events.push({ seq: events.length, ms: performance.now() - start, kind, ...data });
  const row = { type: 'annotation-arm', ...plan, startedAt, events, result: null, failure: null, pass: false };
  let server, dataDir;
  try {
    const [sdk, { chatCompletions }] = await Promise.all([import('../dist/src/index.js'), import('../dist/src/llm/protocol.js')]);
    dataDir = await mkdtemp(join(tmpdir(), 'solaris-annotation-'));
    const ch = channelInput(plan.arm, plan.unprompted);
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
        ? { toolScheduling: { maxConcurrentTools: ch.limits.maxConcurrentTools ?? SLOTS } }
        : {}),
    });
    server = await sdk.createAgentServer({ dataDir, protocol: observedProtocol(chatCompletions, trace),
      providers: [{ id: 'magpie', type: 'chat-completions', baseUrl: ENDPOINT, auth: { scheme: 'bearer', credentialRef: 'live-test' },
        outputLimitField: 'max_tokens', models: [{ id: 'glm-5.3-flash', wireModelId: WIRE_MODEL, contextTokens: plan.contextTokens, maxOutputTokens: MAX_OUTPUT_TOKENS }] }],
      resolveCredential: () => process.env.SOLARIS_REAL_KEY || 'placeholder',
      registeredTools: businessTools(items, sdk, trace), profiles: [profile],
    });
    const session = await server.createSession({ profileId: 'annotation', sessionId: randomUUID() });
    await session.submit(plan.prompt);
    await session.whenIdle();
    row.result = session.turns().at(-1) ?? null;
  } catch (error) {
    row.failure = { phase: 'run', ...errorInfo(error) };
  }
  row.elapsedMs = performance.now() - start;
  try {
    try { await server?.close(); }
    finally { if (dataDir !== undefined) await rm(dataDir, { recursive: true, force: true }); }
  } catch (error) {
    trace('cleanup-error', { error: errorInfo(error) });
    row.failure ??= { phase: 'cleanup', ...errorInfo(error) };
  }
  try {
    const summary = summarizeTrace(events, performance.now() - start);
    const attempts = [...summary.attempts.values()];
    row.requests = attempts.length;
    row.sseConfirmedRequests = attempts.filter(attempt => attempt.confirmed).length;
    row.tokens = tokenUsage(attempts);
    row.slotMs = summary.slotMs;
    row.hostWindowMs = summary.hostWindowMs;
    row.slotOccupancy = summary.hostWindowMs > 0 ? summary.slotMs / ((plan.limits.maxConcurrentTools ?? 1) * summary.hostWindowMs) : null;
    row.quality = gradeBusiness(row.result, summary, items, plan.p2Enabled);
    row.mechanism = plan.arm === 'react' ? ordinaryMechanism(summary, !plan.unprompted)
      : gradeMechanism(summary, items, row.quality, plan.p2Enabled);
    row.pass = row.failure === null && row.quality.pass && row.mechanism.pass;
  } catch (error) {
    trace('scoring-error', { error: errorInfo(error) });
    row.failure ??= { phase: 'scoring', ...errorInfo(error) };
  }
  row.events = events.map(traceForLog);
  console.log(JSON.stringify(row));
  if (!row.pass) process.exitCode = 1;
}

function selfTest() {
  const pair1 = ['--pair', '1', '--arm', 'batch', '--seed', '53101', '--order', 'AB'];
  const pair2 = ['--pair', '2', '--arm', 'p2', '--seed', '53102', '--order', 'BA'];
  assert.equal(parseCli(pair1).armPosition, 1);
  assert.equal(parseCli(pair2).armPosition, 1);
  assert.equal(parseCli([...pair1, '--plan']).mode, 'plan');
  for (const args of [[], [...pair1, '--seed', '42'], [...pair1.slice(0, -1), 'BA'],
    [...pair1.slice(0, 5), '-1', '--order', 'AB'], [...pair1, '--help'], [...pair1, '--mock']]) assert.throws(() => parseCli(args));

  const items = fixture(53101);
  const expected = items.map(expectedAnnotation);
  assert.equal(new Set(items.map(item => item.id)).size, 16);
  assert.deepEqual(expected.map(item => item.label), ['待退款', '已退款', '无需退款', '待退款', '换货处理中', '待退款', '待复核', '已退款',
    '已退款', '无需退款', '已退款', '待退款', '换货处理中', '待退款', '已退款', '换货处理中']);
  const reviews = items.filter(item => item.payment);
  assert.equal(reviews.length, 6);
  assert.equal(items.filter(item => item.support === null).length, 1);
  assert.equal(items.filter(item => item.initialMs >= 7000).length, 4);
  assert.equal(Math.max(...items.map(item => item.initialMs)), 26000);
  assert.deepEqual(items, fixture(53101));
  assert.notEqual(reviews[0].support.ticket, fixture(53102)[1].support.ticket);
  const codes = expected.flatMap(item => item.evidence);
  assert.equal(codes.length, 21);
  assert.equal(new Set(codes).size, codes.length);
  assert.equal(new Set(reviews.map(item => item.support.ticket)).size, reviews.length);
  const bank = reviews[0];
  assert.equal(canReview(bank, bank.support.ticket, new Set()), false);
  assert.equal(canReview(bank, reviews[1].support.ticket, new Set([bank.id])), false);
  assert.equal(canReview(bank, bank.support.ticket, new Set([bank.id])), true);
  const plan = makePlan(parseCli(pair1), items);
  const otherArm = [...pair1];
  otherArm[3] = 'p2';
  assert.equal(plan.fixtureHash, makePlan(parseCli(otherArm), fixture(53101)).fixtureHash);
  assert.notEqual(plan.fixtureHash, makePlan(parseCli(pair2), fixture(53102)).fixtureHash);
  assert.equal(channelInput('batch').limits.maxConcurrentTools, channelInput('p2').limits.maxConcurrentTools);
  assert.equal(Object.hasOwn(channelInput('batch'), 'toolScheduling'), false);
  assert.equal(Object.hasOwn(channelInput('p2'), 'toolScheduling'), true);
  assert.equal(Object.hasOwn(channelInput('p2'), 'background'), false);
  const stepPlan = makePlan({ ...parseCli(pair1), arm: 'react' }, items);
  const asyncPlan = makePlan({ ...parseCli(pair1), arm: 'async8' }, items);
  assert.equal(stepPlan.fixtureHash, asyncPlan.fixtureHash);
  assert.equal(stepPlan.prompt, asyncPlan.prompt);
  assert.equal(stepPlan.limits.maxConcurrentTools, 1);
  assert.equal(asyncPlan.limits.maxConcurrentTools, 8);
  assert.ok(stepPlan.limits.maxModelCalls > 22 && !stepPlan.p2Enabled && asyncPlan.p2Enabled);
  const plain = channelInput('react', true);
  assert.equal(plain.instructions, channelInput('async8', true).instructions);
  assert.equal(Object.hasOwn(plain, 'toolScheduling'), false);
  assert.equal(Object.hasOwn(plain.limits, 'maxConcurrentTools'), false);
  const secretFixtureValues = [...codes, plan.plannedRefusal.code, ...reviews.map(item => item.support.ticket)];
  const modelInstructions = JSON.stringify([plan.prompt, plan.instructions, plan.tools]);
  assert.ok(secretFixtureValues.every(code => !modelInstructions.includes(code)));

  const reviewRow = expected[1];
  assert.equal(gradeAnswerRow(expected, reviewRow).annotated, true);
  assert.equal(gradeAnswerRow(expected, reviewRow).evidenceCorrect, true);
  assert.equal(gradeAnswerRow([...expected, reviewRow], reviewRow).annotated, false);
  assert.equal(gradeAnswerRow([{ ...reviewRow, evidence: [bank.support.ticket] }], reviewRow).evidenceCorrect, false);
  const denial = expected[6];
  assert.equal(gradeAnswerRow([{ ...denial, label: '无需退款' }], denial).labelCorrect, false);
  assert.deepEqual(answerRows('[]'), { format: 'json', rows: [] });
  assert.equal(answerRows('not json').format, null);

  // These are input records for the marker parser. No model or provider protocol runs in this test.
  const refusal = items[6];
  const refused = { start: { callRef: 'original' }, end: { seq: 5 } };
  const late = { call_ref: 'original', content: `${refusal.refusalCode}: ${refusal.refusalCode}` };
  const outbound = (messages, confirmed = true) => ({ confirmed, send: { seq: 6, attempt: 3, payload: { messages } } });
  const lateOutbound = (entry, confirmed) => outbound([
    { role: 'user', content: JSON.stringify({ type: 'tool_scheduling_results', results: [entry] }) },
  ], confirmed);
  assert.deepEqual(failureMarkers(lateOutbound(late), refusal, refused), []);
  assert.deepEqual(failureMarkers(lateOutbound({ ...late, call_ref: 'unrelated', is_error: true }), refusal, refused), []);
  const marked = { ...late, is_error: true };
  assert.deepEqual(failureMarkers(lateOutbound(marked, false), refusal, refused), []);
  assert.deepEqual(failureMarkers(lateOutbound(marked), refusal, refused), [{ attempt: 3, via: 'late-result', entry: marked }]);
  const paired = (batch, receiptId) => outbound([
    { role: 'system', content: `Instructions.\n\nSDK tool receipt errors (one-based [batch, receipt] pairs) [[${batch},1]]. Count only assistant messages with tool calls as batches.` },
    { role: 'assistant', content: 'no tools here' },
    { role: 'assistant', toolCalls: [{ id: 'original-id', name: INITIAL, arguments: '{"case_id":"S07"}' }] },
    { role: 'tool', callId: receiptId, content: late.content },
  ]);
  assert.deepEqual(failureMarkers(paired(2, 'original-id'), refusal, refused), []);
  assert.deepEqual(failureMarkers(paired(1, 'other-id'), refusal, refused), []);
  const [ordinary] = failureMarkers(paired(1, 'original-id'), refusal, refused);
  assert.deepEqual([ordinary.via, ordinary.batch, ordinary.position, ordinary.callId], ['paired-receipt', 1, 1, 'original-id']);
  assert.ok(traceForLog({ kind: 'model-send', payload: paired(1, 'original-id').send.payload }).messages[0].content.startsWith('SDK tool receipt errors'));

  const terminal = (kind, execution, ms) => ({ kind, tool: INITIAL, callRef: 'same-logical-call', execution, ms });
  const sample = summarizeTrace([terminal('tool-start', 1, 2), terminal('tool-start', 2, 5),
    terminal('tool-end', 1, 9), terminal('tool-end', 2, 11)], 12);
  assert.equal(sample.spans.length, 2);
  assert.equal(sample.peakTools, 2);
  assert.equal(sample.slotMs, 13);
  assert.equal(sample.hostWindowMs, 9);
  assert.equal(sample.occupancy, 13 / (9 * SLOTS));
  assert.equal(tokenUsage([]).input.observed, null);
  console.log('Offline checks passed (CLI, paired fixture, annotation, both failure markers and occupancy scoring).');
}

let cli;
try { cli = parseCli(process.argv.slice(2)); }
catch (error) {
  console.error(`${error.message} Use --help for valid options.`);
  process.exitCode = 2;
}
if (cli?.mode === 'help') console.log(HELP);
if (cli?.mode === 'self-test') selfTest();
if (cli?.mode === 'plan' || cli?.mode === 'live') {
  const items = fixture(cli.seed);
  const plan = makePlan(cli, items);
  if (cli.mode === 'plan') console.log(JSON.stringify({ type: 'annotation-plan', ...plan, items }));
  else await runLive(plan, items);
}
