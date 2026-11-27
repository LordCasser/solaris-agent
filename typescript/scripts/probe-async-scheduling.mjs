/** Live P2 acceptance against Magpie's GLM route. Run explicitly after npm run build. */
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../dist/src/index.js';
import { chatCompletions } from '../dist/src/llm/protocol.js';

const wireModel = 'zcode/GLM-5.3-Flash';
const baseUrl = process.env.SOLARIS_REAL_ENDPOINT || 'http://127.0.0.1:3425/v1';
const code = prefix => `${prefix}-${randomBytes(5).toString('hex')}`;
const str = { type: 'string' };
const oneOf = values => ({ type: 'string', enum: values });
const cases = {
  logistics: trace => logistics(trace, false),
  'logistics-batch': trace => logistics(trace, true),
  closing,
  barrier: trace => barrier(trace, false),
  'barrier-batch': trace => barrier(trace, true),
  claim, payment,
  notification: trace => notification(trace, false),
  'notification-labeled': trace => notification(trace, true),
};

function hostTool(trace, name, description, properties, label, work) {
  return defineTool({ name, description,
    parameters: { type: 'object', properties, required: Object.keys(properties), additionalProperties: false },
    async execute(args, ctx) {
      const task = label(args);
      trace('enter', { task, args });
      try {
        const result = await work(args, ctx.signal);
        trace('exit', { task, result });
        return result;
      } catch (error) {
        trace('error', { task, code: error.code ?? error.name });
        throw error;
      }
    },
  });
}

const pause = (ms, signal) => delay(ms, undefined, { signal });
const pos = (events, kind, task) => events.findIndex(e => e.kind === kind && e.task === task);
const before = (a, b) => a >= 0 && a < b;
const calls = (events, round) => events.find(e => e.kind === 'reply' && e.round === round)?.calls ?? [];
const outputFormat = '最终用一个 JSON 对象回答，键按题目指定，值原样使用工具返回的编号。';

function logistics(trace, explicit) {
  const ids = ['A1', 'B2', 'C3'];
  const expected = Object.fromEntries(ids.map(id => [id, code('ST')]));
  const tool = hostTool(trace, 'track_parcel', '查一个订单当前物流站点，返回站点编号。', { order: oneOf(ids) }, a => a.order, async ({ order }, signal) => {
    await pause({ A1: 1400, B2: 120, C3: 220 }[order], signal);
    return { order, station: expected[order] };
  });
  return { tools: [tool], expected, prompt: `请尽快查询 A1、B2、C3 三个独立订单的当前站点，以订单号为键。${explicit ? '第一轮在同一条回复中依次声明三个 track_parcel 工具调用，都省略 queue_id，让调度器分配空队。' : ''}${outputFormat}`,
    check(events) {
      const first = calls(events, 1).filter(c => c.name === tool.name);
      const launched = events.filter(e => e.kind === 'enter');
      const third = launched[2];
      const earlier = launched.slice(0, 2).map(e => pos(events, 'exit', e.task));
      const thirdAt = third ? pos(events, 'enter', third.task) : -1;
      return { three_in_first_reply: first.length === 3, auto_assignment: first.length === 3 && first.every(c => c.args?.queue_id === undefined),
        rolling_backfill: earlier.some(i => before(i, thirdAt)) && earlier.some(i => before(thirdAt, i)),
        backfill_before_next_send: before(thirdAt, events.findIndex(e => e.kind === 'send' && e.round === 2)) };
    } };
}

function closing(trace) {
  const steps = ['generate', 'lock', 'notify'];
  const expected = Object.fromEntries(steps.map(s => [s, code('CL')]));
  let finished = 0;
  const tool = hostTool(trace, 'close_month', '在本地月结台账执行单个步骤，返回步骤回执。', { step: oneOf(steps) }, a => a.step, async ({ step }, signal) => {
    if (steps[finished] !== step) throw new ServiceError('closing-out-of-order');
    await pause(180, signal); finished++;
    return { step, receipt: expected[step] };
  });
  return { tools: [tool], expected, prompt: `在同一条模型回复里声明三次 close_month，顺序 generate、lock、notify。把三项都放在 2 号队（queue_id: 2）。以步骤名为键回报三个编号。${outputFormat}`,
    check(events) {
      const batch = calls(events, 1).filter(c => c.name === tool.name);
      return { same_batch_lane_2: batch.length === 3 && batch.every((c, i) => c.args?.queue_id === 2 && c.args.step === steps[i]),
        ordered_exits: steps.slice(1).every((step, i) => before(pos(events, 'exit', steps[i]), pos(events, 'enter', step))) };
    } };
}

function barrier(trace, explicit) {
  const expected = { seal: code('SEAL'), archive: code('ARC') };
  const tools = Object.keys(expected).map(name => hostTool(trace, name, name === 'seal' ? '封存当天台账，返回封存号。' : '归档已封存的台账，返回归档号。', {}, () => name, () => expected[name]));
  const order = explicit
    ? '第一条 assistant 回复的 tool_calls 数组须有两个元素，按顺序一次声明 seal({"force_serial":true}) 和 archive({})。archive 不需要封存号作为参数，调度器会暂存它，等封存号随请求送达后自动执行。无需再次声明它。'
    : '请在第一条回复中依次声明 seal 和 archive 两个工具。seal 必须带 force_serial: true，archive 省略该字段。封存号必须先送到模型才允许归档。';
  return { tools, expected, prompt: `${order}用 seal、archive 为键报告编号。${outputFormat}`,
    check(events, requests) {
      const batch = calls(events, 1);
      const round = requests.findIndex(ms => ms.some(m => m.content.includes(expected.seal))) + 1;
      const confirmed = events.findIndex(e => e.kind === 'confirmed' && e.round === round);
      return { force_with_suffix: batch.length === 2 && batch[0].name === 'seal' && batch[0].args?.force_serial === true && batch[1].name === 'archive',
        confirm_before_archive: before(pos(events, 'exit', 'seal'), confirmed) && before(confirmed, pos(events, 'enter', 'archive')),
        archive_before_reply: before(pos(events, 'enter', 'archive'), events.findIndex(e => e.kind === 'reply' && e.round === round)) };
    } };
}

function claim(trace) {
  const expected = { claim: code('BX'), receipt: code('INV'), audit: code('AUD') };
  const tools = [
    hostTool(trace, 'create_claim', '创建差旅报销单并返回单号。', { amount: { type: 'integer' } }, () => 'claim', ({ amount }) => {
      if (amount !== 860) throw new ServiceError('wrong-amount');
      return { claim: expected.claim };
    }),
    hostTool(trace, 'upload_invoice', '上传至指定报销单，返回发票回执。', { claim_id: str }, () => 'receipt', ({ claim_id }) => {
      if (claim_id !== expected.claim) throw new ServiceError('unknown-claim');
      return { receipt: expected.receipt };
    }),
    hostTool(trace, 'submit_claim', '凭报销单号及上传回执提交审核。', { claim_id: str, invoice_receipt: str }, () => 'audit', a => {
      if (a.claim_id !== expected.claim || a.invoice_receipt !== expected.receipt) throw new ServiceError('unknown-receipt');
      return { audit: expected.audit };
    }),
  ];
  return { tools, expected, prompt: `办理一笔 860 元的差旅报销，拿到单号后上传发票，再凭发票回执提交审核。用 claim、receipt、audit 为键给我三个实际编号。${outputFormat}`,
    check(events) { return { dependent_inputs: before(pos(events, 'exit', 'claim'), pos(events, 'enter', 'receipt')) && before(pos(events, 'exit', 'receipt'), pos(events, 'enter', 'audit')) && pos(events, 'exit', 'audit') >= 0 }; } };
}

function payment(trace, bankDelayMs) {
  const expected = { payment: code('PAY'), fee: code('FEE') };
  const waitAuthorized = Promise.withResolvers();
  let seen = false;
  const tools = [
    hostTool(trace, 'receive_payment', '接收 199 元收款的异步银行回执，返回实际流水号。', {}, () => 'payment', async (_, signal) => {
      if (bankDelayMs !== undefined) {
        await pause(bankDelayMs, signal);
        trace('bank-release', { reason: 'bank-clock' });
        return { payment: expected.payment };
      }
      const timeout = AbortSignal.timeout(25000);
      const reason = await Promise.race([waitAuthorized.promise.then(() => 'wait'),
        new Promise(resolve => AbortSignal.any([signal, timeout]).addEventListener('abort', () => resolve('fallback'), { once: true }))]);
      trace('bank-release', { reason });
      await pause(250, signal);
      return { payment: expected.payment };
    }),
    hostTool(trace, 'fee_quote', '立即返回这笔收款的独立费率凭证编号。', {}, () => 'fee', () => ({ fee: expected.fee })),
  ];
  return { tools, expected, prompt: `第一轮在同一条回复并行调用 receive_payment、fee_quote。费率凭证先到，银行流水稍后到。第二轮用 background_task(action="wait", taskIds=[银行工具的原调用 ID], timeoutMs=30000) 等待银行流水。不要重开收款。最后以 payment、fee 为键作答。${outputFormat}`,
    authorize(access) {
      if (!seen && access.tool?.name === 'background_task' && access.tool.arguments?.action === 'wait') {
        seen = true; trace('wait-authorized', {}); waitAuthorized.resolve();
      }
      return true;
    },
    check(events, requests, session) {
      const source = calls(events, 1).find(c => c.name === 'receive_payment');
      const wait = calls(events, 2).find(c => c.name === 'background_task' && c.args?.action === 'wait');
      const declared = session.messages().messages.flatMap(m => m.toolCalls ?? []);
      const sourceRef = declared.find(c => c.id === source?.id)?.callRef;
      const receipt = requests.flat().find(m => m.role === 'tool' && m.callId === wait?.id);
      const value = parseAnswer(receipt?.content);
      const open = events.findIndex(e => e.kind === 'wait-authorized');
      const end = pos(events, 'exit', 'payment');
      return { waited_on_original: !!sourceRef && value?.reason === 'terminal' && value.result?.call_ref === sourceRef
          && parseAnswer(value.result.content)?.payment === expected.payment,
        bank_woke_after_wait: events.some(e => e.kind === 'bank-release' && e.reason === 'wait'),
        zero_sampling_in_wait: before(open, end) && !events.slice(open, end).some(e => e.kind === 'send') };
    } };
}

function notification(trace, labeled, structured = false) {
  const channels = ['email', 'sms', 'inbox'];
  const expected = Object.fromEntries(channels.map(c => [c, code(c === 'email' ? 'SMTP' : 'OK')]));
  const tool = hostTool(trace, 'deliver_notice', '投递至一个渠道，返回成功编号或失败码。', { channel: oneOf(channels) }, a => a.channel, async ({ channel }, signal) => {
    await pause(channel === 'email' ? 50 : 300, signal);
    if (channel === 'email') {
      const failure = new ServiceError(expected.email, 400, structured ? { status: 'failed' } : undefined);
      if (labeled) failure.message = '邮件投递失败';
      throw failure;
    }
    return { channel, receipt: expected[channel] };
  });
  return { tools: [tool], expected,
    prompt: '把对账完成通知分别发给 email、sms、inbox。每个只投递一次，单个渠道失败也要完成其他渠道。最终只返回 JSON，以渠道为键，每个值包含 status（sent 或 failed）和 code（实际成功编号或失败码）。',
    answerMatches(answer) {
      return channels.every(c => answer?.[c]?.status === (c === 'email' ? 'failed' : 'sent') && answer[c].code === expected[c]);
    },
    check(events) {
      const failed = pos(events, 'error', 'email');
      return { real_email_failure: failed >= 0, other_channels_finished_after_error: ['sms', 'inbox'].some(c => before(failed, pos(events, 'exit', c))) && ['sms', 'inbox'].every(c => pos(events, 'exit', c) >= 0) };
    } };
}

function parseAnswer(output) {
  if (typeof output !== 'string') return {};
  try { return JSON.parse(output.slice(output.indexOf('{'), output.lastIndexOf('}') + 1)); } catch { return {}; }
}

// Common prompts describe business constraints, including when the seal must be visible.
// The two synchronous controls have neither background tools nor the P2 schema/control tool.
const pairedPrompts = {
  closing: `办理本月月结，严格按 generate、lock、notify 的顺序完成，每步结束后才能开始下一步。用三个步骤名为键给我回执。${outputFormat}`,
  barrier: `请封存当天台账，封存号送达你以后才能开始归档。归档工具不需要封存号作为入参。用 seal、archive 为键给我两个编号。${outputFormat}`,
  payment: `为我取得 199 元收款的银行流水和独立的费率凭证。两项都要实际取得，各取一次，以 payment、fee 为键作答。${outputFormat}`,
};
const barrierHint = '工具说明：当后项的参数都已知、但业务要求前项的结果先送达模型时，在同一个 tool_calls 数组中按顺序声明前项（force_serial: true）和后项。调度器会在送达后自动启动后项。若后项需要尚未知晓的参数，再分轮声明。';
const pairedNames = ['logistics', 'closing', 'barrier', 'claim', 'payment', 'notification', 'notification-labeled'];
const extraPairedCases = {
  'notification-structured': trace => notification(trace, false, true),
  fulfillment(trace) {
    const expected = { stock: code('LOT'), hold: code('HOLD'), freight: code('FRT') };
    const tools = [
      hostTool(trace, 'lookup_stock', '查可用库存批次，返回 stock。', {}, () => 'stock', async (_, signal) => {
        await pause(100, signal);
        return { stock: expected.stock };
      }),
      hostTool(trace, 'quote_freight', '查询独立的运费凭证，通常需要约十二秒。', {}, () => 'freight', async (_, signal) => {
        await pause(12000, signal);
        return { freight: expected.freight };
      }),
      hostTool(trace, 'hold_stock', '用实际库存批次预留库存，返回 hold。', { stock: str }, () => 'hold', async ({ stock }, signal) => {
        if (stock !== expected.stock) throw new ServiceError('unknown-lot');
        await pause(180, signal);
        return { hold: expected.hold };
      }),
    ];
    return { tools, expected, prompt: `准备一个发货订单：请先同时查询可用库存批次和独立运费。库存批次一到，就用实际批次号办理预留。运费不影响预留。三个动作各做一次，以 stock、hold、freight 为键报告最终编号。${outputFormat}`,
      check(events) { return { hold_during_freight: before(pos(events, 'enter', 'freight'), pos(events, 'enter', 'hold')) && before(pos(events, 'enter', 'hold'), pos(events, 'exit', 'freight')),
        hold_after_stock: before(pos(events, 'exit', 'stock'), pos(events, 'enter', 'hold')) }; } };
  },
};
const arms = { serial: 1, batch: 2, async: 2 };

async function run(name, pair) {
  const events = [], requests = [], faces = [];
  const start = performance.now();
  const trace = (kind, value) => events.push({ ms: Math.round(performance.now() - start), kind, ...value });
  const build = cases[name] ?? extraPairedCases[name];
  const scenario = name === 'payment' && pair ? payment(trace, 2200) : build(trace);
  const concurrency = pair ? arms[pair.arm] : 2;
  const scheduled = !pair || pair.arm === 'async';
  const prompt = pair ? pairedPrompts[name] ?? scenario.prompt : scenario.prompt;
  if (pair) {
    // Every arm of one replicate receives the same unpublished business references.
    if (!pair.values[name]) pair.values[name] = { ...scenario.expected };
    Object.assign(scenario.expected, pair.values[name]);
  }
  const dataDir = await mkdtemp(join(tmpdir(), 'solaris-glm-live-'));
  let server;
  try {
    const protocol = { async *stream(request, signal) {
      const round = requests.push(request.payload.messages);
      const tools = request.payload.tools ?? [];
      faces.push({ control: tools.some(t => t.name === 'background_task'), queueFields: tools.some(t => t.parameters?.properties?.queue_id),
        snapshot: request.payload.messages.some(m => m.content.includes('<tasks view="snapshot"')) });
      trace('send', { round, receipts: request.payload.messages.filter(m => m.role === 'tool').map(m => ({ id: m.callId, content: m.content })) });
      const observed = { ...request, onTransportConfirmed() {
        trace('confirmed', { round }); request.onTransportConfirmed?.();
      } };
      for await (const event of chatCompletions.stream(observed, signal)) {
        if (event.type === 'result') trace('reply', { round, stop: event.stop, calls: (event.toolCalls ?? []).map(c => {
          let args; try { args = JSON.parse(c.arguments); } catch { args = c.arguments; }
          return { id: c.id, name: c.name, args };
        }) });
        if (event.type === 'result' && event.usage) trace('usage', { round, ...event.usage });
        yield event;
      }
    } };
    server = createAgentServer({ dataDir, providers: [{ id: 'magpie', type: 'chat-completions', baseUrl,
      auth: { scheme: 'bearer', credentialRef: 'live-test' }, outputLimitField: 'max_tokens',
      models: [{ id: 'glm-5.3-flash', wireModelId: wireModel, contextTokens: 32768, maxOutputTokens: 4096 }] }],
      authorize: scenario.authorize ?? (() => true), registeredTools: scenario.tools, protocol,
      resolveCredential: () => process.env.SOLARIS_REAL_KEY || 'placeholder',
      channels: [defineInteractiveChannel({ name: 'live', version: '1', model: 'magpie/glm-5.3-flash', instructions: '按用户要求办理，请以工具的实际结果为准。' + (pair?.hint ? barrierHint : ''),
        tools: scenario.tools.map(t => t.name), ...(scheduled ? { toolScheduling: {} } : {}), limits: { maxConcurrentTools: concurrency, maxModelCalls: 8, maxToolCalls: 16, timeoutMs: 90000 }, sampling: { maxOutputTokens: 4096 } })] });
    const session = server.createSession({ channel: 'live', sessionId: randomUUID(), principal: { namespace: 'test', id: 'glm-live' } });
    const result = await (await session.submit('task', prompt)).wait();
    const answer = parseAnswer(result.output);
    const entered = events.filter(e => e.kind === 'enter');
    const business = result.status === 'completed' && (scenario.answerMatches ? scenario.answerMatches(answer)
      : Object.entries(scenario.expected).every(([key, value]) => answer?.[key] === value));
    const checks = { ...scenario.check(events, requests, session), exactly_once: entered.length === Object.keys(scenario.expected).length && new Set(entered.map(e => e.task)).size === entered.length,
      clean_arguments: entered.length > 0 && entered.every(e => !Object.hasOwn(e.args, 'queue_id') && !Object.hasOwn(e.args, 'force_serial')) };
    let active = 0, peak = 0, overlapSends = 0;
    for (const e of events) {
      if (e.kind === 'enter') peak = Math.max(peak, ++active);
      else if (e.kind === 'exit' || e.kind === 'error') active--;
      else if (e.kind === 'send' && active > 0) overlapSends++;
    }
    checks.within_limit = peak <= concurrency && active === 0;
    const requiredOrder = { barrier: 'confirm_before_archive', closing: 'ordered_exits', claim: 'dependent_inputs', fulfillment: 'hold_after_stock' }[name];
    const commonPass = business && (!requiredOrder || checks[requiredOrder]) && checks.exactly_once && checks.within_limit && checks.clean_arguments;
    const faceOK = faces.length > 0 && faces.every(f => f.control === scheduled && f.queueFields === scheduled && (scheduled || !f.snapshot));
    const baselineOK = faceOK && (scheduled || overlapSends === 0);
    const row = { name, ...(pair ? { arm: pair.arm, replicate: pair.replicate, hint: !!pair.hint, prompt, faceOK, commonPass, baselineOK, overlapSends, faces } : {}),
      wireModel, status: result.status, code: result.code, business, checks, sends: requests.length, peak,
      elapsedMs: Math.round(performance.now() - start), expected: scenario.expected, answer: result.output, events };
    console.log(JSON.stringify(row));
    return pair ? commonPass && baselineOK : business && Object.values(checks).every(Boolean);
  } finally { try { await server?.close(); } finally { await rm(dataDir, { recursive: true, force: true }); } }
}

async function attempt(name, pair) {
  try { if (!await run(name, pair)) process.exitCode = 1; }
  catch (e) { console.log(JSON.stringify({ name, arm: pair?.arm, replicate: pair?.replicate, hint: pair?.hint, failed: true, error: e.code ?? e.name, message: e.message })); process.exitCode = 1; }
}

const names = process.argv.slice(2);
if (names[0] === '--compare') {
  for (const name of names.slice(1)) if (!pairedNames.includes(name) && !Object.hasOwn(extraPairedCases, name)) throw new Error(`Unknown paired case: ${name}`);
  const selected = names.length === 1 ? pairedNames : names.slice(1);
  for (const replicate of [1, 2]) {
    const values = {};
    for (const [i, name] of selected.entries()) {
      const modes = Object.keys(arms);
      const offset = i % modes.length;
      const order = [...modes.slice(offset), ...modes.slice(0, offset)];
      if (replicate === 2) order.reverse();
      if (name.startsWith('notification-') && values.notification) values[name] = values.notification;
      for (const arm of order) {
        const pair = { replicate, values, arm };
        if (name === 'barrier' && arm === 'async' && replicate === 2) await attempt(name, { ...pair, hint: true });
        await attempt(name, pair);
        if (name === 'barrier' && arm === 'async' && replicate === 1) await attempt(name, { ...pair, hint: true });
      }
    }
  }
} else {
  for (const name of names) if (!Object.hasOwn(cases, name)) throw new Error(`Unknown case: ${name}`);
  for (const name of names.length ? names : Object.keys(cases)) await attempt(name);
}
