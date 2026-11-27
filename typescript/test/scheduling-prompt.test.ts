/** Packaged scheduling system text: tier composition, `{{limit}}` rendering and the fixed byte budgets.

    The async-scheduling guidance is the session-stable part of the system
    prefix, so what a tier renders has to be exactly the reviewed asset and
    nothing else. This file covers the two assets through their loading entry,
    [schedulingPrompt.ts](../src/core/model/schedulingPrompt.ts): the
    lightweight tier states overlap facts alone, the control tier adds queue
    order, the transport barrier and the single explicit wait, and neither
    repeats the control tool's parameter contract from
    [schedulingControl.ts](../src/core/tool/schedulingControl.ts).

    Assembling the rendered text into the `version: 5` projection belongs to
    [schedule-projection.test.ts](schedule-projection.test.ts). */
import assert from 'node:assert/strict';
import test from 'node:test';
import { schedulingGuidance } from '../src/core/model/schedulingPrompt.js';

/** The repo's documented prompt-size proxy: 4 UTF-8 bytes per token. */
const BYTES_PER_TOKEN = 4;
/** Tier 1 lightweight asset: ≤80 tokens. */
const BASE_BYTES = 80 * BYTES_PER_TOKEN;
/** Tier 2 orchestration supplement: ≤180 tokens. */
const CONTROL_BYTES = 180 * BYTES_PER_TOKEN;

test('both tiers render the limit and leave no placeholder behind', () => {
  const overlap = schedulingGuidance(6, 'overlap');
  const control = schedulingGuidance(6, 'control');
  for (const [tier, text] of [['overlap', overlap], ['control', control]] as const) {
    assert.ok(!text.includes('{{limit}}'), `${tier} must render every placeholder`);
    assert.ok(text.includes('capped at 6'), `${tier} must carry the supplied limit`);
  }
  assert.ok(control.includes('1 to 6'), 'the control supplement carries the queue range');
});

test('the lightweight tier states overlap facts only', () => {
  const overlap = schedulingGuidance(4, 'overlap');
  for (const term of ['background_task', 'queue_id', 'force_serial', 'taskIds', 'wait']) {
    assert.ok(!overlap.includes(term), `overlap must not mention ${term}`);
  }
  assert.ok(!overlap.includes('{'), 'overlap must not carry a JSON example');
  assert.ok(overlap.includes('tool_scheduling_results'), 'overlap names the late-result message');
});

test('the control supplement adds the orchestration vocabulary', () => {
  const control = schedulingGuidance(4, 'control');
  for (const term of ['queue_id', 'force_serial', 'background_task']) {
    assert.ok(control.includes(term), `control must state ${term}`);
  }
});

test('the control supplement restates no parameter detail of the control tool', () => {
  const control = schedulingGuidance(4, 'control');
  assert.ok(!control.includes('taskIds'), 'the wait target list belongs to the tool schema only');
  assert.ok(!control.includes('{') && !control.includes('['), 'the supplement pastes no JSON arguments example');
});

test('the control tier is the base asset plus the supplement', () => {
  const overlap = schedulingGuidance(8, 'overlap');
  const control = schedulingGuidance(8, 'control');
  assert.ok(control.startsWith(`${overlap}\n\n`), 'the supplement is appended after the same base text');
});

test('two consecutive calls render identical text', () => {
  for (const mode of ['overlap', 'control'] as const) {
    assert.equal(schedulingGuidance(8, mode), schedulingGuidance(8, mode));
  }
  assert.notEqual(schedulingGuidance(8, 'overlap'), schedulingGuidance(8, 'control'));
});

test('both assets stay inside their byte budgets after substitution', () => {
  // A one-digit limit is the documented budget baseline: both ends of that
  // width render the same number of bytes, so one substitution covers it.
  for (const limit of [1, 9]) {
    const overlap = schedulingGuidance(limit, 'overlap');
    const control = schedulingGuidance(limit, 'control');
    assert.ok(Buffer.byteLength(overlap, 'utf8') <= BASE_BYTES, `overlap must stay within ${BASE_BYTES} bytes`);
    const supplement = control.slice(overlap.length + 2);
    assert.ok(Buffer.byteLength(supplement, 'utf8') <= CONTROL_BYTES, `control must stay within ${CONTROL_BYTES} bytes`);
  }
});
